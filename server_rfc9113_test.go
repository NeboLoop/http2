package http2

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

// dialRaw connects to s and sends the preface and one SETTINGS frame with
// exactly the given payload, nothing else: no INITIAL_WINDOW_SIZE unless the
// payload carries it.
func dialRaw(t *testing.T, s *Server, settings []byte) (*Conn, net.Listener) {
	t.Helper()

	s.cnf.defaults()

	ln := fasthttputil.NewInmemoryListener()
	go serve(s, ln)

	nc, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}

	c := NewConn(nc, ConnOpts{})
	if err := WritePreface(c.bw); err != nil {
		t.Fatal(err)
	}
	writeRawFrame(t, c, byte(FrameSettings), 0, 0, settings)

	return c, ln
}

// sendRequest opens stream id with method and path; with body, the request
// stays open for DATA.
func sendRequest(t *testing.T, c *Conn, id uint32, method, path string, body bool) {
	t.Helper()

	err := c.writeFrame(makeHeaders(id, c.enc, true, !body, map[string]string{
		string(StringAuthority): "localhost",
		string(StringMethod):    method,
		string(StringPath):      path,
		string(StringScheme):    "https",
	}))
	if err != nil {
		t.Fatal(err)
	}
}

// expectClosed checks the server closed the TCP connection: a read ends
// in EOF within a short deadline.
func expectClosed(t *testing.T, c *Conn) {
	t.Helper()

	_ = c.c.SetReadDeadline(time.Now().Add(2 * time.Second))

	if _, err := io.Copy(io.Discard, c.br); err != nil {
		t.Fatalf("the connection is still open: %s", err)
	}
}

// expectBody reads the HEADERS and DATA of stream id and checks the body.
func expectBody(t *testing.T, c *Conn, id uint32, want string) {
	t.Helper()

	fr := nextFrame(t, c)
	if fr.Type() == FrameGoAway {
		ga := fr.Body().(*GoAway)
		t.Fatalf("GOAWAY(last_stream=%d, %s: %s) instead of the response on stream %d",
			ga.Stream(), ga.Code(), ga.Data(), id)
	}
	if fr.Type() != FrameHeaders || fr.Stream() != id {
		t.Fatalf("got %s on stream %d, want HEADERS on stream %d", fr.Type(), fr.Stream(), id)
	}

	var body []byte
	for {
		fr = nextFrame(t, c)
		if fr.Type() == FrameGoAway {
			ga := fr.Body().(*GoAway)
			t.Fatalf("GOAWAY(last_stream=%d, %s: %s) instead of the body of stream %d",
				ga.Stream(), ga.Code(), ga.Data(), id)
		}
		if fr.Type() == FrameResetStream {
			t.Fatalf("RST_STREAM(%s) on stream %d instead of the body of stream %d",
				fr.Body().(*RstStream).Code(), fr.Stream(), id)
		}
		if fr.Type() != FrameData || fr.Stream() != id {
			t.Fatalf("got %s on stream %d, want DATA on stream %d", fr.Type(), fr.Stream(), id)
		}

		data := fr.Body().(*Data)
		body = append(body, data.Data()...)
		if data.EndStream() {
			break
		}
	}

	if string(body) != want {
		t.Fatalf("stream %d: got body %q, want %q", id, body, want)
	}
}

// requestBlock encodes the header block of a GET for path with c's encoder,
// pseudo-headers added to the dynamic table, ":authority: localhost" last:
// a split before its final byte falls inside a string literal.
func requestBlock(c *Conn, path string) []byte {
	h := AcquireFrame(FrameHeaders).(*Headers)
	defer ReleaseFrame(h)

	hf := AcquireHeaderField()
	defer ReleaseHeaderField(hf)

	for _, kv := range [][2]string{
		{string(StringMethod), "GET"},
		{string(StringScheme), "https"},
		{string(StringPath), path},
		{string(StringAuthority), "localhost"},
	} {
		hf.Set(kv[0], kv[1])
		c.enc.AppendHeaderField(h, hf, true)
	}

	return append([]byte(nil), h.Headers()...)
}

// RFC 9113 §6.5.2: a setting the client does not send keeps its initial
// value. Without SETTINGS_INITIAL_WINDOW_SIZE the send window is 65,535, so
// the response body comes, not only its headers.
func TestSettingsWithoutInitialWindowSizeGetTheBody(t *testing.T) {
	c, ln := dialRaw(t, helloServer(0), nil)
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)
	expectBody(t, c, 1, "Hello world")

	// And with a SETTINGS frame that sets something else.
	c2, ln2 := dialRaw(t, helloServer(0), buildSettingsPayload(uint32(MaxConcurrentStreams), 100))
	defer c2.Close()
	defer ln2.Close()

	sendGet(t, c2, 1)
	expectBody(t, c2, 1, "Hello world")
}

// RFC 9113 §4.2: a frame larger than the server's SETTINGS_MAX_FRAME_SIZE
// (16,384, the value the server advertises) is a FRAME_SIZE_ERROR. The
// server answers with a GOAWAY naming the last stream and closes the
// connection. A frame of exactly the maximum is accepted. The client's own
// SETTINGS_MAX_FRAME_SIZE bounds what the server sends, not what it
// accepts.
func TestFrameOverMaxFrameSizeIsFrameSizeError(t *testing.T) {
	t.Run("client default", func(t *testing.T) {
		testFrameOverMaxFrameSize(t, nil)
	})
	t.Run("client max frame size 1MB", func(t *testing.T) {
		testFrameOverMaxFrameSize(t, buildSettingsPayload(uint32(MaxFrameSize), 1<<20))
	})
}

func testFrameOverMaxFrameSize(t *testing.T, settings []byte) {
	s := helloServer(0)
	s.s.Handler = func(ctx *fasthttp.RequestCtx) {
		_, _ = io.WriteString(ctx, string(rune('0'+len(ctx.Request.Body())%10)))
	}

	c, ln := dialRaw(t, s, settings)
	defer c.Close()
	defer ln.Close()

	max := int(defaultDataFrameSize)

	sendRequest(t, c, 1, "POST", "/upload", true)
	writeRawFrame(t, c, byte(FrameData), byte(FlagEndStream), 1, bytes.Repeat([]byte{'a'}, max))
	expectBody(t, c, 1, "4") // 16384 % 10

	// Stream 3 is open: the server's WINDOW_UPDATE for its first DATA shows
	// it processed the HEADERS, so the GOAWAY names stream 3.
	sendRequest(t, c, 3, "POST", "/upload", true)
	writeRawFrame(t, c, byte(FrameData), 0, 3, []byte("first"))
	if fr := nextFrame(t, c); fr.Type() != FrameWindowUpdate || fr.Stream() != 3 {
		t.Fatalf("got %s on stream %d, want WINDOW_UPDATE on stream 3", fr.Type(), fr.Stream())
	}

	writeRawFrame(t, c, byte(FrameData), byte(FlagEndStream), 3, bytes.Repeat([]byte{'a'}, max+1))

	expectGoAway(t, c, FrameSizeError, 3)
	expectClosed(t, c)
}

// RFC 9113 §5.4.1: after the GOAWAY for a connection error the server
// closes the TCP connection.
func TestConnectionErrorClosesTheConnection(t *testing.T) {
	c, ln, err := getConn(helloServer(0))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)
	expectResponse(t, c, 1)

	// A connection WINDOW_UPDATE of 0 is a PROTOCOL_ERROR (§6.9).
	writeRawFrame(t, c, byte(FrameWindowUpdate), 0, 0, []byte{0, 0, 0, 0})

	expectGoAway(t, c, ProtocolError, 1)
	expectClosed(t, c)
}

// The idle GOAWAY is graceful: a stream still in flight when the idle
// timeout passes finishes, then the GOAWAY(NO_ERROR) comes and the
// connection closes.
func TestIdleGoAwayLetsInFlightStreamsFinish(t *testing.T) {
	s := helloServer(300 * time.Millisecond)
	s.s.Handler = func(ctx *fasthttp.RequestCtx) {
		time.Sleep(time.Second)
		_, _ = io.WriteString(ctx, "slow")
	}

	c, ln, err := getConn(s)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendGet(t, c, 1)
	expectBody(t, c, 1, "slow")

	expectGoAway(t, c, NoError, 1)
	expectClosed(t, c)
}

// RFC 9113 §4.3: the header block of a refused stream is still decoded, so
// the dynamic-table entries it adds are there for later streams. Stream 3
// is refused (MaxConcurrentStreams is 1) after its header block, in one
// HEADERS or split across HEADERS and CONTINUATION, added
// ":path: /refused" to the table; stream 5 refers to that entry by its
// index.
func TestRefusedStreamKeepsHPACKInStep(t *testing.T) {
	t.Run("headers", func(t *testing.T) { testRefusedStreamKeepsHPACKInStep(t, false) })
	t.Run("continuation", func(t *testing.T) { testRefusedStreamKeepsHPACKInStep(t, true) })
}

func testRefusedStreamKeepsHPACKInStep(t *testing.T, split bool) {
	release := make(chan struct{})
	s := helloServer(0)
	s.cnf.MaxConcurrentStreams = 1
	s.s.Handler = func(ctx *fasthttp.RequestCtx) {
		if string(ctx.Path()) == "/block" {
			<-release
		}
		_, _ = io.WriteString(ctx, string(ctx.Path()))
	}

	c, ln, err := getConn(s)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	sendRequest(t, c, 1, "GET", "/block", false)

	// Stream 3's ":path: /refused" is a literal with incremental indexing.
	block := requestBlock(c, "/refused")

	if split {
		cut := len(block) - 3
		writeRawFrame(t, c, byte(FrameHeaders), byte(FlagEndStream), 3, block[:cut])
		writeRawFrame(t, c, byte(FrameContinuation), byte(FlagEndHeaders), 3, block[cut:])
	} else {
		writeRawFrame(t, c, byte(FrameHeaders), byte(FlagEndStream|FlagEndHeaders), 3, block)
	}

	fr := nextFrame(t, c)
	if fr.Type() != FrameResetStream || fr.Stream() != 3 || fr.Body().(*RstStream).Code() != RefusedStreamError {
		t.Fatalf("got %s on stream %d, want RST_STREAM(REFUSED_STREAM) on stream 3", fr.Type(), fr.Stream())
	}

	close(release)
	expectBody(t, c, 1, "/block")

	// Every field of stream 5 is in the dynamic table now: ":path: /refused"
	// goes out as an index only the refused block defined.
	sendRequest(t, c, 5, "GET", "/refused", false)
	expectBody(t, c, 5, "/refused")
}

// RFC 9113 §6.2: the END_STREAM of a HEADERS frame takes effect when its
// header block ends. A request whose header block goes on in CONTINUATION
// frames reaches the handler whole, once, and is answered.
func TestEndStreamWaitsForTheEndOfTheHeaderBlock(t *testing.T) {
	s := helloServer(0)
	s.s.Handler = func(ctx *fasthttp.RequestCtx) {
		_, _ = io.WriteString(ctx, string(ctx.Method())+" "+string(ctx.Host())+string(ctx.Path()))
	}

	c, ln, err := getConn(s)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	block := requestBlock(c, "/continued")
	cut := len(block) - 3

	writeRawFrame(t, c, byte(FrameHeaders), byte(FlagEndStream), 1, block[:cut])
	writeRawFrame(t, c, byte(FrameContinuation), 0, 1, block[cut:cut+1])
	writeRawFrame(t, c, byte(FrameContinuation), byte(FlagEndHeaders), 1, block[cut+1:])

	expectBody(t, c, 1, "GET localhost/continued")
}
