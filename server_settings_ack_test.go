package http2

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// TestStreamsOpenedBeforeTheClientKnewAreNotRefused: on a connection
// ConfigForConn limits to 2 streams (the server's own limit is 100), a
// strict client sends three requests with its preface, then, once it has
// the server's SETTINGS, its ACK and a fourth request it had committed to
// before (x/net's client writes such a stream's HEADERS after its ACK).
// None is refused. Once those have ended, the connection's limit holds: of
// three new streams at once, the third is refused. Before, the third
// stream sent with the preface was refused with REFUSED_STREAM.
func TestStreamsOpenedBeforeTheClientKnewAreNotRefused(t *testing.T) {
	upload := &ServerConfig{MaxConcurrentStreams: 2, MaxWindowSize: 4 << 20}
	cnf := ServerConfig{
		MaxConcurrentStreams: 100,
		ConfigForConn:        func(net.Conn) *ServerConfig { return upload },
	}
	cnf.defaults()
	s := &Server{
		s: &fasthttp.Server{
			// Answers once the whole body is in.
			Handler: func(ctx *fasthttp.RequestCtx) {
				_, _ = io.Copy(io.Discard, ctx.RequestBodyStream())
			},
			StreamRequestBody: true,
			ReadTimeout:       time.Minute,
		},
		cnf: cnf,
	}
	ln := serveNamed(t, s, "up")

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

	// read reads what the server sends until it has been quiet for a
	// while. It fails on a reset of any stream but refuse, and reports
	// whether refuse was refused and how many streams the server ended.
	read := func(refuse uint32) (refused bool, ended int) {
		t.Helper()
		for {
			_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			f, err := h.fr.ReadFrame()
			var quiet interface{ Timeout() bool }
			if errors.As(err, &quiet) && quiet.Timeout() {
				return refused, ended
			}
			if err != nil {
				t.Fatal(err)
			}
			switch f := f.(type) {
			case *xhttp2.SettingsFrame:
				if n, _ := f.Value(xhttp2.SettingMaxConcurrentStreams); !f.IsAck() && n != 2 {
					t.Fatalf("MAX_CONCURRENT_STREAMS %d, want 2", n)
				}
			case *xhttp2.RSTStreamFrame:
				if f.StreamID != refuse || f.ErrCode != xhttp2.ErrCodeRefusedStream {
					t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
				}
				refused = true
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
	end := func(ids ...uint32) {
		t.Helper()
		for _, id := range ids {
			if err := h.fr.WriteData(id, true, nil); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Three with the preface, before a byte of the server's.
	for id := uint32(1); id <= 5; id += 2 {
		h.open(t, id)
	}
	read(0)
	// The ACK, then the one it had committed to before.
	if err := h.fr.WriteSettingsAck(); err != nil {
		t.Fatal(err)
	}
	h.open(t, 7)
	if refused, _ := read(0); refused {
		t.Fatal("a stream opened before the client knew the limit was refused")
	}

	end(1, 3, 5, 7)
	if _, ended := read(0); ended != 4 {
		t.Fatalf("%d of the 4 streams answered", ended)
	}

	// The connection's limit holds now.
	for id := uint32(9); id <= 13; id += 2 {
		h.open(t, id)
	}
	if refused, _ := read(13); !refused {
		t.Fatal("stream 13 was not refused past the connection's limit of 2")
	}
}
