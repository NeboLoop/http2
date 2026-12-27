package http2

import (
	"bytes"
	"errors"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// limitedConnServer serves a server whose own stream limit is 100 and
// that gives each connection a limit of 2 (ConfigForConn), as the edge
// does for its upload name. A request is answered once its whole body is
// in.
func limitedConnServer(t *testing.T) *fasthttputil.InmemoryListener {
	t.Helper()

	upload := &ServerConfig{MaxConcurrentStreams: 2, MaxWindowSize: 4 << 20}
	cnf := ServerConfig{
		MaxConcurrentStreams: 100,
		ConfigForConn:        func(net.Conn) *ServerConfig { return upload },
	}
	cnf.defaults()
	s := &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				_, _ = io.Copy(io.Discard, ctx.RequestBodyStream())
			},
			StreamRequestBody: true,
			ReadTimeout:       time.Minute,
		},
		cnf: cnf,
	}

	return serveNamed(t, s, "up")
}

// rawConn is a client driven frame by frame. It has sent its preface and
// SETTINGS, and acknowledges the server's SETTINGS only when the test does.
type rawConn struct {
	*handshake
	c net.Conn
}

func dialUnacked(t *testing.T, ln *fasthttputil.InmemoryListener) *rawConn {
	t.Helper()

	c, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Write([]byte(xhttp2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	h := &handshake{fr: xhttp2.NewFramer(c, c), hb: &bytes.Buffer{}}
	h.enc = hpack.NewEncoder(h.hb)
	if err := h.fr.WriteSettings(); err != nil {
		t.Fatal(err)
	}

	return &rawConn{handshake: h, c: c}
}

// read reads what the server sends until it has been quiet for a while,
// and reports the streams it refused and how many streams it ended. It
// keeps the server's MAX_CONCURRENT_STREAMS in maxStreams, and fails on a
// GOAWAY or a reset other than REFUSED_STREAM.
func (rc *rawConn) read(t *testing.T) (refused []uint32, ended int) {
	t.Helper()

	for {
		_ = rc.c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		f, err := rc.fr.ReadFrame()
		var quiet interface{ Timeout() bool }
		if errors.As(err, &quiet) && quiet.Timeout() {
			return refused, ended
		}
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.SettingsFrame:
			if !f.IsAck() {
				rc.maxStreams, _ = f.Value(xhttp2.SettingMaxConcurrentStreams)
			}
		case *xhttp2.RSTStreamFrame:
			if f.ErrCode != xhttp2.ErrCodeRefusedStream {
				t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
			}
			refused = append(refused, f.StreamID)
		case *xhttp2.GoAwayFrame:
			t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
		case *xhttp2.HeadersFrame:
			if f.StreamEnded() {
				ended++
			}
		case *xhttp2.DataFrame:
			if f.StreamEnded() {
				ended++
			}
		}
	}
}

// openRange opens the streams from first to last (odd IDs) with bodies that
// stay open.
func (rc *rawConn) openRange(t *testing.T, first, last uint32) {
	t.Helper()

	for id := first; id <= last; id += 2 {
		rc.open(t, id)
	}
}

// end ends the bodies of the streams from first to last (odd IDs).
func (rc *rawConn) end(t *testing.T, first, last uint32) {
	t.Helper()

	for id := first; id <= last; id += 2 {
		if err := rc.fr.WriteData(id, true, nil); err != nil {
			t.Fatal(err)
		}
	}
}

// wantRefused fails unless the streams refused are want, in order.
func wantRefused(t *testing.T, got []uint32, want ...uint32) {
	t.Helper()

	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("streams refused: %v, want %v", got, want)
	}
}

// TestStreamsOpenedBeforeTheClientKnewAreNotRefused: on a connection
// ConfigForConn limits to 2 streams (the server's own limit is 100), a
// strict client sends three requests with its preface, then, once it has
// the server's SETTINGS, its ACK and a fourth request it had committed to
// before (x/net's client writes such a stream's HEADERS after its ACK).
// None is refused. Once those have ended, the connection's limit holds: of
// three new streams at once, the third is refused. Before, the third
// stream sent with the preface was refused with REFUSED_STREAM.
func TestStreamsOpenedBeforeTheClientKnewAreNotRefused(t *testing.T) {
	rc := dialUnacked(t, limitedConnServer(t))

	// Three with the preface, before a byte of the server's.
	rc.openRange(t, 1, 5)
	refused, _ := rc.read(t)
	wantRefused(t, refused)
	if rc.maxStreams != 2 {
		t.Fatalf("MAX_CONCURRENT_STREAMS %d, want 2", rc.maxStreams)
	}
	// The ACK, then the one it had committed to before.
	if err := rc.fr.WriteSettingsAck(); err != nil {
		t.Fatal(err)
	}
	rc.open(t, 7)
	if refused, _ := rc.read(t); len(refused) > 0 {
		t.Fatalf("streams %v, opened before the client knew the limit, were refused", refused)
	}

	rc.end(t, 1, 7)
	if _, ended := rc.read(t); ended != 4 {
		t.Fatalf("%d of the 4 streams answered", ended)
	}

	// The connection's limit holds now.
	rc.openRange(t, 9, 13)
	refused, _ = rc.read(t)
	wantRefused(t, refused, 13)
}

// Before the client's ACK a connection's streams are held to the server's
// own limit, 100, and no further: the 101st stream opened with the preface
// is refused.
func TestStreamPastTheServersLimitBeforeTheAckIsRefused(t *testing.T) {
	rc := dialUnacked(t, limitedConnServer(t))

	rc.openRange(t, 1, 201)
	refused, _ := rc.read(t)
	wantRefused(t, refused, 201)
}

// A client that never has fewer than 2 streams open when it opens the next
// one after its ACK is never held to the connection's 2: it keeps the
// server's 100 for the life of the connection, and the 101st open stream
// is refused each time it gets there.
func TestClientThatNeverComesUnderTheLimitKeepsTheServersLimit(t *testing.T) {
	rc := dialUnacked(t, limitedConnServer(t))

	rc.openRange(t, 1, 3)
	refused, _ := rc.read(t)
	wantRefused(t, refused)
	if err := rc.fr.WriteSettingsAck(); err != nil {
		t.Fatal(err)
	}

	// Streams 1 and 3 stay open throughout: 98 more make 100, the next is
	// refused.
	rc.openRange(t, 5, 199)
	rc.open(t, 201)
	refused, _ = rc.read(t)
	wantRefused(t, refused, 201)

	// Those 98 end, and the connection is back at 2 open: still 100.
	rc.end(t, 5, 199)
	if refused, ended := rc.read(t); len(refused) > 0 || ended != 98 {
		t.Fatalf("%d of 98 streams answered, %v refused", ended, refused)
	}
	rc.openRange(t, 203, 397)
	rc.open(t, 399)
	refused, _ = rc.read(t)
	wantRefused(t, refused, 399)
}
