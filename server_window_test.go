package http2

import (
	"bytes"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// namedConn is a connection as a ConfigForConn sees it, carrying the name
// the client asked for (a TLS server name, in a real server).
type namedConn struct {
	net.Conn
	name string
}

// serveNamed serves s on a new in-memory listener whose connections carry
// name, and returns the listener.
func serveNamed(t *testing.T, s *Server, name string) *fasthttputil.InmemoryListener {
	t.Helper()

	ln := fasthttputil.NewInmemoryListener()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.ServeConn(namedConn{Conn: c, name: name})
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	return ln
}

// handshake is what the server says at the start of a connection: its
// SETTINGS, and the increment of the WINDOW_UPDATE that opens the
// connection's receive window.
type handshake struct {
	fr            *xhttp2.Framer
	enc           *hpack.Encoder
	hb            *bytes.Buffer
	maxStreams    uint32
	initialWindow uint32
	connIncrement uint32

	maxHeaderListSize uint32
}

// dialHandshake opens a connection to ln, sends the preface and an empty
// SETTINGS, and reads the server's SETTINGS and connection WINDOW_UPDATE.
func dialHandshake(t *testing.T, ln *fasthttputil.InmemoryListener) *handshake {
	t.Helper()

	c, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))

	if _, err := c.Write([]byte(xhttp2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	h := &handshake{fr: xhttp2.NewFramer(c, c), hb: &bytes.Buffer{}}
	h.enc = hpack.NewEncoder(h.hb)
	if err := h.fr.WriteSettings(); err != nil {
		t.Fatal(err)
	}

	var settings, update bool
	for !settings || !update {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.SettingsFrame:
			if f.IsAck() {
				continue
			}
			settings = true
			h.maxStreams, _ = f.Value(xhttp2.SettingMaxConcurrentStreams)
			h.initialWindow, _ = f.Value(xhttp2.SettingInitialWindowSize)
			h.maxHeaderListSize, _ = f.Value(xhttp2.SettingMaxHeaderListSize)
			_ = h.fr.WriteSettingsAck()
		case *xhttp2.WindowUpdateFrame:
			if f.StreamID == 0 {
				update = true
				h.connIncrement = f.Increment
			}
		}
	}

	return h
}

// open starts a POST on stream id whose body stays open.
func (h *handshake) open(t *testing.T, id uint32) {
	t.Helper()

	h.hb.Reset()
	for _, f := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "localhost"},
		{Name: ":path", Value: "/upload"},
	} {
		_ = h.enc.WriteField(f)
	}
	if err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
		StreamID:      id,
		BlockFragment: h.hb.Bytes(),
		EndHeaders:    true,
	}); err != nil {
		t.Fatal(err)
	}
}

// send writes n body bytes on stream id, in frames of the protocol's
// initial maximum size.
func (h *handshake) send(t *testing.T, id uint32, n int) {
	t.Helper()

	chunk := make([]byte, 16384)
	for n > 0 {
		m := len(chunk)
		if n < m {
			m = n
		}
		if err := h.fr.WriteData(id, false, chunk[:m]); err != nil {
			t.Fatal(err)
		}
		n -= m
	}
}

// parked is a server whose handlers never read their bodies, so every byte
// a client sends stays unread on the connection.
func parked(t *testing.T, cnf ServerConfig) *Server {
	t.Helper()

	block := make(chan struct{})
	t.Cleanup(func() { close(block) })

	cnf.defaults()
	return &Server{
		s: &fasthttp.Server{
			Handler:           func(*fasthttp.RequestCtx) { <-block },
			StreamRequestBody: true,
			ReadTimeout:       time.Minute,
		},
		cnf: cnf,
	}
}

// TestMaxWindowSizeSetsTheReceiveWindows: MaxWindowSize is the window each
// stream gets (SETTINGS_INITIAL_WINDOW_SIZE) and what the handshake's
// WINDOW_UPDATE adds to the connection's; unset, it is 1 MiB.
func TestMaxWindowSizeSetsTheReceiveWindows(t *testing.T) {
	for _, tc := range []struct {
		name string
		cnf  ServerConfig
		want uint32
	}{
		{"default", ServerConfig{}, 1 << 20},
		{"4 MiB", ServerConfig{MaxWindowSize: 4 << 20}, 4 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := dialHandshake(t, serveNamed(t, parked(t, tc.cnf), ""))
			if h.initialWindow != tc.want || h.connIncrement != tc.want {
				t.Fatalf("SETTINGS_INITIAL_WINDOW_SIZE %d and connection WINDOW_UPDATE %d, want %d for both",
					h.initialWindow, h.connIncrement, tc.want)
			}
		})
	}
}

// TestConnectionHoldsAtMostItsWindowUnread: however many streams a client
// spreads its bytes over, a connection whose handlers read nothing holds at
// most its window (65,535 + MaxWindowSize) of body; the next byte past it is
// a connection error, never more memory.
func TestConnectionHoldsAtMostItsWindowUnread(t *testing.T) {
	const window = 4 << 20

	h := dialHandshake(t, serveNamed(t, parked(t, ServerConfig{MaxWindowSize: window}), ""))
	h.open(t, 1)
	h.open(t, 3)
	h.send(t, 1, window) // stream 1's whole window
	h.send(t, 3, 65535)  // the rest of the connection's
	h.send(t, 3, 1)      // one byte past it

	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatalf("no GOAWAY for a byte past the connection window: %v", err)
		}
		switch f := f.(type) {
		case *xhttp2.RSTStreamFrame:
			t.Fatalf("stream %d reset with %s: the streams were within their windows", f.StreamID, f.ErrCode)
		case *xhttp2.GoAwayFrame:
			if f.ErrCode != xhttp2.ErrCodeFlowControl {
				t.Fatalf("GOAWAY %s, want FLOW_CONTROL_ERROR", f.ErrCode)
			}
			return
		}
	}
}

// TestConfigForConnServesEachConnectionItsOwn: the config ConfigForConn
// picks for a connection sets its stream limit and its windows, advertised
// and enforced; a connection it returns nil for keeps the server's.
func TestConfigForConnServesEachConnectionItsOwn(t *testing.T) {
	upload := &ServerConfig{MaxConcurrentStreams: 2, MaxWindowSize: 4 << 20}
	s := parked(t, ServerConfig{
		MaxConcurrentStreams: 100,
		ConfigForConn: func(c net.Conn) *ServerConfig {
			if nc, ok := c.(namedConn); ok && nc.name == "up" {
				return upload
			}
			return nil
		},
	})

	site := dialHandshake(t, serveNamed(t, s, "site"))
	if site.maxStreams != 100 || site.initialWindow != 1<<20 || site.connIncrement != 1<<20 {
		t.Fatalf("site: MAX_CONCURRENT_STREAMS %d, INITIAL_WINDOW_SIZE %d, connection WINDOW_UPDATE %d; want 100, 1 MiB, 1 MiB",
			site.maxStreams, site.initialWindow, site.connIncrement)
	}

	up := dialHandshake(t, serveNamed(t, s, "up"))
	if up.maxStreams != 2 || up.initialWindow != 4<<20 || up.connIncrement != 4<<20 {
		t.Fatalf("up: MAX_CONCURRENT_STREAMS %d, INITIAL_WINDOW_SIZE %d, connection WINDOW_UPDATE %d; want 2, 4 MiB, 4 MiB",
			up.maxStreams, up.initialWindow, up.connIncrement)
	}

	// Its stream limit is the one enforced: the third stream at once is
	// refused.
	for id := uint32(1); id <= 5; id += 2 {
		up.open(t, id)
	}
	for {
		f, err := up.fr.ReadFrame()
		if err != nil {
			t.Fatalf("no stream refused past the connection's limit of 2: %v", err)
		}
		if rst, ok := f.(*xhttp2.RSTStreamFrame); ok {
			if rst.StreamID != 5 || rst.ErrCode != xhttp2.ErrCodeRefusedStream {
				t.Fatalf("stream %d reset with %s, want stream 5 refused", rst.StreamID, rst.ErrCode)
			}
			return
		}
	}
}

// TestConfigureServerAndConfigTakesTheDefaults: a server set up with
// ConfigureServerAndConfig, which takes no ServerConfig, serves the
// defaults (1024 streams, a 1 MiB window) and answers a request, as one
// set up with ConfigureServer and an empty ServerConfig does.
func TestConfigureServerAndConfigTakesTheDefaults(t *testing.T) {
	s := ConfigureServerAndConfig(&fasthttp.Server{
		Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetStatusCode(fasthttp.StatusNoContent) },
	}, &tls.Config{})

	h := dialHandshake(t, serveNamed(t, s, ""))
	if h.maxStreams != 1024 || h.initialWindow != 1<<20 || h.connIncrement != 1<<20 {
		t.Fatalf("MAX_CONCURRENT_STREAMS %d, INITIAL_WINDOW_SIZE %d, connection WINDOW_UPDATE %d; want 1024, 1 MiB, 1 MiB",
			h.maxStreams, h.initialWindow, h.connIncrement)
	}

	h.hb.Reset()
	for _, f := range []hpack.HeaderField{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "localhost"},
		{Name: ":path", Value: "/"},
	} {
		_ = h.enc.WriteField(f)
	}
	if err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
		StreamID:      1,
		BlockFragment: h.hb.Bytes(),
		EndHeaders:    true,
		EndStream:     true,
	}); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatalf("no answer to the request: %v", err)
		}
		switch f := f.(type) {
		case *xhttp2.RSTStreamFrame:
			t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
		case *xhttp2.HeadersFrame:
			return
		}
	}
}
