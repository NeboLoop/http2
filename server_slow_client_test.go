package http2

import (
	"bufio"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	xhttp2 "golang.org/x/net/http2"
)

// slowConn reads at most rate bytes a second, as a client on a slow link.
type slowConn struct {
	net.Conn
	rate int
}

func (c *slowConn) Read(b []byte) (int, error) {
	const tick = 20 * time.Millisecond
	if step := c.rate / int(time.Second/tick); len(b) > step {
		b = b[:step]
	}
	time.Sleep(tick)
	return c.Conn.Read(b)
}

// bufferedListener gives each connection a send buffer that takes a whole
// response at once, as an autotuned one does on a long download.
type bufferedListener struct{ net.Listener }

func (l bufferedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		_ = c.(*net.TCPConn).SetWriteBuffer(2 << 20)
	}
	return c, err
}

// startTCP serves handler over HTTP/2 on a TCP socket. gone receives a value
// each time a connection's ServeConn has returned.
func startTCP(t *testing.T, idle time.Duration, cnf ServerConfig, handler fasthttp.RequestHandler) (addr string, gone chan struct{}) {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })

	cnf.defaults()
	s := &Server{s: &fasthttp.Server{
		Handler:     handler,
		IdleTimeout: idle,
		Logger:      log.New(io.Discard, "", 0),
	}, cnf: cnf}

	gone = make(chan struct{}, 8)
	ln := bufferedListener{l}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_ = s.ServeConn(c)
				gone <- struct{}{}
			}()
		}
	}()

	return l.Addr().String(), gone
}

func h2ClientOver(t *testing.T, dial func() (net.Conn, error)) *http.Client {
	tr := &xhttp2.Transport{
		AllowHTTP: true,
		DialTLS:   func(string, string, *tls.Config) (net.Conn, error) { return dial() },
	}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr}
}

// A client that reads slowly gets every byte of a response the server wrote
// long before: the connection is not idle while the response is on its way,
// however many idle periods that takes.
func TestSlowClientGetsTheWholeResponsePastTheIdleTime(t *testing.T) {
	const size, rate, idle = 1 << 20, 256 << 10, 500 * time.Millisecond

	for name, ping := range map[string]time.Duration{
		"pings": 200 * time.Millisecond, "no periodic pings": -1,
	} {
		t.Run(name, func(t *testing.T) {
			var handled atomic.Int64
			addr, gone := startTCP(t, idle, ServerConfig{PingInterval: ping}, func(ctx *fasthttp.RequestCtx) {
				ctx.SetBodyStream(&patternBody{left: size}, size)
				handled.Store(time.Now().UnixNano())
			})
			client := h2ClientOver(t, func() (net.Conn, error) {
				c, err := net.Dial("tcp", addr)
				return &slowConn{c, rate}, err
			})

			start := time.Now()
			res, err := client.Get("http://localhost/reel.mp4")
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			n, err := io.Copy(io.Discard, res.Body)
			if err != nil || n != size {
				t.Fatalf("got %d of %d bytes after %s: %v", n, size, time.Since(start), err)
			}
			if took := time.Since(start); took < 4*idle {
				t.Fatalf("the response took %s: too fast to outlast the idle time", took)
			}

			// Delivered, and no further request: now it is idle.
			select {
			case <-gone:
			case <-time.After(10 * time.Second):
				t.Fatal("the connection is still open long after the client has everything")
			}
		})
	}
}

// A client that has received its response and asks for nothing more is let go
// at the idle time.
func TestIdleConnectionIsClosedAtTheIdleTime(t *testing.T) {
	const idle = time.Second
	addr, gone := startTCP(t, idle, ServerConfig{PingInterval: 100 * time.Millisecond}, func(ctx *fasthttp.RequestCtx) {
		_, _ = io.WriteString(ctx, "hello")
	})
	client := h2ClientOver(t, func() (net.Conn, error) { return net.Dial("tcp", addr) })

	res, err := client.Get("http://localhost/")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	answered := time.Now()

	select {
	case <-gone:
		if took := time.Since(answered); took < idle/2 || took > 2*idle {
			t.Fatalf("closed %s after the response, want about %s", took, idle)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("an idle connection was not closed")
	}
}

// A client that stops reading with a response on its way, and sends nothing,
// is let go once it has shown no progress for maxSilence idle periods.
func TestClientThatStopsReadingIsLetGo(t *testing.T) {
	const idle = 200 * time.Millisecond
	for name, size := range map[string]int64{
		"response in the send buffer": 1 << 20,
		"writer blocked":              3 << 20,
	} {
		t.Run(name, func(t *testing.T) {
			addr, gone := startTCP(t, idle, ServerConfig{PingInterval: 50 * time.Millisecond}, func(ctx *fasthttp.RequestCtx) {
				ctx.SetBodyStream(&patternBody{left: size}, int(size))
			})
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()

			_, _ = io.WriteString(c, xhttp2.ClientPreface)
			fr := xhttp2.NewFramer(c, nil)
			_ = fr.WriteSettings(xhttp2.Setting{ID: xhttp2.SettingInitialWindowSize, Val: 1 << 30})
			_ = fr.WriteWindowUpdate(0, 1<<30)
			enc := AcquireHPACK()
			h := makeHeaders(1, enc, true, true, map[string]string{
				string(StringAuthority): "localhost",
				string(StringMethod):    "GET",
				string(StringPath):      "/",
				string(StringScheme):    "https",
			})
			bw := bufio.NewWriter(c)
			_, _ = h.WriteTo(bw)
			if err := bw.Flush(); err != nil {
				t.Fatal(err)
			}
			start := time.Now()

			select {
			case <-gone:
				if took := time.Since(start); took < 2*idle {
					t.Fatalf("let go after %s, before it could be called dead", took)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("a client that takes nothing is held for good")
			}
		})
	}
}

// The close of an idle connection is not a reset: a request that crosses the
// GOAWAY leaves the client its GOAWAY and a clean end to read.
func TestIdleCloseIsNotAReset(t *testing.T) {
	const idle = 300 * time.Millisecond
	addr, _ := startTCP(t, idle, ServerConfig{PingInterval: 50 * time.Millisecond}, func(ctx *fasthttp.RequestCtx) {})
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	_, _ = io.WriteString(c, xhttp2.ClientPreface)
	fr := xhttp2.NewFramer(c, c)
	_ = fr.WriteSettings()

	// The client is busy elsewhere while the server closes, and writes
	// before it reads.
	time.Sleep(idle + 200*time.Millisecond)
	for i := 0; i < 3; i++ {
		if err := fr.WritePing(true, [8]byte{}); err != nil {
			t.Fatalf("writing after the server's GOAWAY: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	goAway := false
	for {
		f, err := fr.ReadFrame()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal("the connection was not ended")
		}
		if err != nil {
			if !goAway || !errors.Is(err, io.EOF) {
				t.Fatalf("GOAWAY read: %v, then %v; want the GOAWAY, then EOF", goAway, err)
			}
			return
		}
		if _, ok := f.(*xhttp2.GoAwayFrame); ok {
			goAway = true
		}
	}
}

// The answer to a client's PING keeps its data while it is queued, whatever
// happens to the frame it answers: the read loop releases that one.
func TestPingAckIsItsOwnFrame(t *testing.T) {
	sc := &serverConn{writer: make(chan *FrameHeader, 1)}
	ping := &Ping{data: [8]byte{1, 2, 3}}
	sc.handlePing(ping)
	ping.SetAck(false)
	ping.SetData(make([]byte, 8))

	if ack := (<-sc.writer).Body().(*Ping); !ack.IsAck() || ack.data != [8]byte{1, 2, 3} {
		t.Fatalf("queued ack=%v data=%v, want an ACK with the client's data", ack.IsAck(), ack.data)
	}
}
