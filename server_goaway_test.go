package http2

import (
	"io"
	"testing"
	"time"

	"github.com/dgrr/http2/http2utils"
	"github.com/valyala/fasthttp"
)

func helloServer(idle time.Duration) *Server {
	return &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				io.WriteString(ctx, "Hello world")
			},
			ReadTimeout: time.Second * 5,
			IdleTimeout: idle,
		},
	}
}

// writeRawFrame writes a frame of any type, known or not, and flushes it.
func writeRawFrame(t *testing.T, c *Conn, kind, flags byte, stream uint32, payload []byte) {
	t.Helper()

	var h [DefaultFrameSize]byte
	http2utils.Uint24ToBytes(h[:3], uint32(len(payload)))
	h[3] = kind
	h[4] = flags
	http2utils.Uint32ToBytes(h[5:], stream)

	if _, err := c.bw.Write(h[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := c.bw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := c.bw.Flush(); err != nil {
		t.Fatal(err)
	}
}

// nextFrame returns the next frame the server sends, skipping the
// connection's SETTINGS, WINDOW_UPDATE and PING frames. A GOAWAY is returned
// as a frame.
func nextFrame(t *testing.T, c *Conn) *FrameHeader {
	t.Helper()

	_ = c.c.SetReadDeadline(time.Now().Add(5 * time.Second))

	for {
		fr, err := ReadFrameFrom(c.br)
		if err != nil {
			t.Fatalf("reading a frame: %s", err)
		}

		if fr.Stream() == 0 {
			switch fr.Type() {
			case FrameSettings, FrameWindowUpdate, FramePing:
				ReleaseFrameHeader(fr)
				continue
			}
		}

		return fr
	}
}

func sendGet(t *testing.T, c *Conn, id uint32) {
	t.Helper()

	err := c.writeFrame(makeHeaders(id, c.enc, true, true, map[string]string{
		string(StringAuthority): "localhost",
		string(StringMethod):    "GET",
		string(StringPath):      "/hello/world",
		string(StringScheme):    "https",
	}))
	if err != nil {
		t.Fatal(err)
	}
}

// expectResponse reads the HEADERS and the DATA that end stream id.
func expectResponse(t *testing.T, c *Conn, id uint32) {
	t.Helper()

	for _, want := range []FrameType{FrameHeaders, FrameData} {
		fr := nextFrame(t, c)
		if fr.Type() == FrameGoAway {
			ga := fr.Body().(*GoAway)
			t.Fatalf("GOAWAY(last_stream=%d, %s: %s) instead of the response on stream %d",
				ga.Stream(), ga.Code(), ga.Data(), id)
		}
		if fr.Type() != want || fr.Stream() != id {
			t.Fatalf("got %s on stream %d, want %s on stream %d", fr.Type(), fr.Stream(), want, id)
		}
		ReleaseFrameHeader(fr)
	}
}

func expectGoAway(t *testing.T, c *Conn, code ErrorCode, last uint32) {
	t.Helper()

	fr := nextFrame(t, c)
	if fr.Type() != FrameGoAway {
		t.Fatalf("got %s on stream %d, want GOAWAY", fr.Type(), fr.Stream())
	}

	ga := fr.Body().(*GoAway)
	if ga.Code() != code || ga.Stream() != last {
		t.Fatalf("got GOAWAY(last_stream=%d, %s: %s), want GOAWAY(last_stream=%d, %s)",
			ga.Stream(), ga.Code(), ga.Data(), last, code)
	}
}

// RFC 9113 §4.1 and §5.5: frames of an unknown type are ignored, on the
// connection and on a stream. PRIORITY_UPDATE (RFC 9218, type 0x10) is the
// one browsers send.
func TestUnknownFrameTypesAreIgnored(t *testing.T) {
	c, ln, err := getConn(helloServer(0))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)

	// PRIORITY_UPDATE for stream 1: prioritized stream id, then "u=0".
	writeRawFrame(t, c, 0x10, 0, 0, []byte{0, 0, 0, 1, 'u', '=', '0'})
	writeRawFrame(t, c, 0x10, 0, 1, []byte{0, 0, 0, 1, 'u', '=', '0'})
	// A type above 0x7f, with flags and a payload.
	writeRawFrame(t, c, 0xfa, 0xff, 1, []byte("extension"))

	expectResponse(t, c, 1)

	// The connection is still usable.
	sendGet(t, c, 3)
	expectResponse(t, c, 3)
}

// RFC 9113 §6.10: inside a header block only CONTINUATION may come; any
// other frame, of an unknown type too, is a connection PROTOCOL_ERROR.
func TestUnknownFrameInsideHeaderBlockIsProtocolError(t *testing.T) {
	c, ln, err := getConn(helloServer(0))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	err = c.writeFrame(makeHeaders(1, c.enc, false, true, map[string]string{
		string(StringAuthority): "localhost",
		string(StringMethod):    "GET",
		string(StringPath):      "/hello/world",
		string(StringScheme):    "https",
	}))
	if err != nil {
		t.Fatal(err)
	}

	writeRawFrame(t, c, 0x10, 0, 0, []byte{0, 0, 0, 1, 'u', '=', '0'})
	writeRawFrame(t, c, byte(FrameContinuation), byte(FlagEndHeaders), 1, nil)

	fr := nextFrame(t, c)
	if fr.Type() != FrameGoAway {
		t.Fatalf("got %s on stream %d, want GOAWAY", fr.Type(), fr.Stream())
	}

	// The GOAWAY may race the HEADERS into the stream loop, so last_stream is
	// 0 or 1: only the code is certain.
	if ga := fr.Body().(*GoAway); ga.Code() != ProtocolError {
		t.Fatalf("got GOAWAY(%s: %s), want PROTOCOL_ERROR", ga.Code(), ga.Data())
	}
}

// RFC 9113 §6.8: a connection error's GOAWAY names the last stream the
// server processed, so the client does not retry streams 1 and 3.
func TestConnectionErrorGoAwayNamesLastStream(t *testing.T) {
	c, ln, err := getConn(helloServer(0))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)
	expectResponse(t, c, 1)
	sendGet(t, c, 3)
	expectResponse(t, c, 3)

	// A connection WINDOW_UPDATE of 0 is a PROTOCOL_ERROR (§6.9).
	writeRawFrame(t, c, byte(FrameWindowUpdate), 0, 0, []byte{0, 0, 0, 0})

	expectGoAway(t, c, ProtocolError, 3)
}

// The idle timeout's GOAWAY names the last stream the server answered.
func TestIdleGoAwayNamesLastStream(t *testing.T) {
	c, ln, err := getConn(helloServer(500 * time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)
	expectResponse(t, c, 1)
	sendGet(t, c, 3)
	expectResponse(t, c, 3)

	expectGoAway(t, c, NoError, 3)
}
