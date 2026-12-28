package http2

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// headerListCap is the most of a header list (RFC 7541 §4.1: each field's
// name, value and 32) the server takes in one header block by default.
const headerListCap = 64 << 10

// headerListServer serves every request with the length of its x-last
// header, and counts in served the requests its handler sees.
func headerListServer(t *testing.T, cnf ServerConfig, served *int32) *fasthttputil.InmemoryListener {
	t.Helper()

	cnf.defaults()

	return serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				atomic.AddInt32(served, 1)
				ctx.SetBodyString(strconv.Itoa(len(ctx.Request.Header.Peek("x-last"))))
			},
			MaxRequestBodySize: 1 << 10,
		},
		cnf: cnf,
	}, "")
}

// literal is name: value as an HPACK literal with a new name, neither
// Huffman-coded: without indexing (RFC 7541 §6.2.2), or with incremental
// indexing (§6.2.1), when it becomes the newest entry of the dynamic table.
func literal(indexed bool, name, value string) []byte {
	b := []byte{0x00}
	if indexed {
		b[0] = 0x40
	}
	b = appendString(b, []byte(name), false)

	return appendString(b, []byte(value), false)
}

// getFields are the pseudo-header fields of a GET for path, as literals
// without indexing, and the size of their header list.
func getFields(path string) (fields [][]byte, size int) {
	for _, kv := range [][2]string{
		{":method", "GET"},
		{":scheme", "https"},
		{":path", path},
		{":authority", "localhost"},
	} {
		fields = append(fields, literal(false, kv[0], kv[1]))
		size += len(kv[0]) + len(kv[1]) + 32
	}

	return fields, size
}

// requestOfSize is the header block of a GET whose header list is size
// bytes: its pseudo-headers, x-fill fields of up to 4,000 bytes, and last
// "x-last", a 1,000-byte value with incremental indexing. x-last is the
// last field the header list counts, and the newest entry of the dynamic
// table once the block is decoded.
func requestOfSize(t *testing.T, size int) [][]byte {
	t.Helper()

	const lastLen = 1000

	fields, n := getFields("/")
	rest := size - n - (len("x-last") + lastLen + 32)
	for i := 0; rest > 0; i++ {
		name := fmt.Sprintf("x-fill-%02d", i)
		v := len(name) + 32
		if rest-v > 4000 {
			v += 4000
		} else {
			v = rest
		}
		if v <= len(name)+32 {
			t.Fatalf("no room for a value in the last x-fill of a %d-byte header list", size)
		}
		fields = append(fields, literal(false, name, strings.Repeat("a", v-len(name)-32)))
		rest -= v
	}

	return append(fields, literal(true, "x-last", strings.Repeat("l", lastLen)))
}

// writeBlock writes fields as the header block of stream id: as many
// whole fields in each frame as the protocol's initial maximum frame size
// (16,384) takes, in a HEADERS frame and then CONTINUATION frames.
func (h *handshake) writeBlock(t *testing.T, id uint32, endStream bool, fields [][]byte) {
	t.Helper()

	var frags [][]byte
	var cur []byte
	for _, f := range fields {
		if len(cur)+len(f) > 16384 {
			frags = append(frags, cur)
			cur = nil
		}
		cur = append(cur, f...)
	}
	frags = append(frags, cur)

	err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
		StreamID:      id,
		BlockFragment: frags[0],
		EndStream:     endStream,
		EndHeaders:    len(frags) == 1,
	})
	for i := 1; err == nil && i < len(frags); i++ {
		err = h.fr.WriteContinuation(id, i == len(frags)-1, frags[i])
	}
	if err != nil {
		t.Fatal(err)
	}
}

// response reads until the response of stream id ends and returns its
// status and body. It fails on a GOAWAY or a reset of stream id.
func (h *handshake) response(t *testing.T, id uint32) (status, body string) {
	t.Helper()

	if h.fr.ReadMetaHeaders == nil {
		h.fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	}

	for ended := false; !ended; {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.GoAwayFrame:
			t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
		case *xhttp2.RSTStreamFrame:
			if f.StreamID == id {
				t.Fatalf("stream %d reset with %s", id, f.ErrCode)
			}
		case *xhttp2.MetaHeadersFrame:
			if f.StreamID == id {
				status = f.PseudoValue("status")
				ended = f.StreamEnded()
			}
		case *xhttp2.DataFrame:
			if f.StreamID == id {
				body += string(f.Data())
				ended = f.StreamEnded()
			}
		}
	}

	return status, body
}

// expectReset reads until stream id is reset and fails unless the reset
// is code.
func (h *handshake) expectReset(t *testing.T, id uint32, code xhttp2.ErrCode) {
	t.Helper()

	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.GoAwayFrame:
			t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
		case *xhttp2.RSTStreamFrame:
			if f.StreamID == id {
				if f.ErrCode != code {
					t.Fatalf("stream %d reset with %s, want %s", id, f.ErrCode, code)
				}
				return
			}
		}
	}
}

// RFC 9113 §6.5.2: the server's SETTINGS carry the most header list it
// takes in one header block, so a client knows not to send more.
func TestSettingsCarryMaxHeaderListSize(t *testing.T) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))

	if h.maxHeaderListSize != headerListCap {
		t.Fatalf("SETTINGS_MAX_HEADER_LIST_SIZE is %d, want %d", h.maxHeaderListSize, headerListCap)
	}
}

// A header list of exactly the cap, in a HEADERS frame and four
// CONTINUATION frames, is served whole: its last field reaches the handler.
func TestHeaderListAtTheCapIsServed(t *testing.T) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))

	h.writeBlock(t, 1, true, requestOfSize(t, headerListCap))

	if status, body := h.response(t, 1); status != "200" || body != "1000" {
		t.Fatalf("answered %s %q, want 200 \"1000\"", status, body)
	}
}

// A header list one byte past the cap is answered 431, as x/net's server
// answers it, and the connection goes on. The field past the cap was
// decoded all the same, so the HPACK dynamic table stays in step with the
// client: the next request names that field by its index alone, and is
// served with it. With a body to follow, the 431 is a complete response
// and the stream is reset with NO_ERROR (RFC 9113 §8.1), and the body the
// client sends regardless is dropped.
func TestHeaderListPastTheCapIs431(t *testing.T) {
	t.Run("request ended", func(t *testing.T) { testHeaderListPastTheCapIs431(t, false) })
	t.Run("body to follow", func(t *testing.T) { testHeaderListPastTheCapIs431(t, true) })
}

func testHeaderListPastTheCapIs431(t *testing.T, body bool) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))

	h.writeBlock(t, 1, !body, requestOfSize(t, headerListCap+1))
	if body {
		if err := h.fr.WriteData(1, false, make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}

	if status, _ := h.response(t, 1); status != "431" {
		t.Fatalf("a header list past the cap answered %s, want 431", status)
	}
	if body {
		h.expectReset(t, 1, xhttp2.ErrCodeNo)
		if err := h.fr.WriteData(1, true, make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}
	if n := atomic.LoadInt32(&served); n != 0 {
		t.Fatalf("the handler saw %d requests, want none", n)
	}

	// 0xbe is index 62: the newest entry of the dynamic table, x-last.
	fields, _ := getFields("/next")
	h.writeBlock(t, 3, true, append(fields, []byte{0xbe}))

	if status, got := h.response(t, 3); status != "200" || got != "1000" {
		t.Fatalf("the request after it answered %s %q, want 200 \"1000\"", status, got)
	}
}

// A request body past fasthttp.Server.MaxRequestBodySize is answered 413.
// While the client is still sending its body, the upload is stopped with a
// reset of NO_ERROR after the complete response (RFC 9113 §8.1). When the
// DATA frame past the limit ends the request, the stream gets no reset: the
// client has sent all of it, and the response closes the stream (RFC 9113
// §5.1). It used to get one.
func TestBufferedBodyPastMaxRequestBodySizeIs413(t *testing.T) {
	t.Run("body to follow", func(t *testing.T) { testBodyPastMaxRequestBodySizeIs413(t, false) })
	t.Run("request ended", func(t *testing.T) { testBodyPastMaxRequestBodySizeIs413(t, true) })
}

func testBodyPastMaxRequestBodySizeIs413(t *testing.T, ended bool) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))

	h.open(t, 1)
	if err := h.fr.WriteData(1, ended, make([]byte, 2<<10)); err != nil {
		t.Fatal(err)
	}

	if status, _ := h.response(t, 1); status != "413" {
		t.Fatalf("answered %s, want 413", status)
	}
	if !ended {
		h.expectReset(t, 1, xhttp2.ErrCodeNo)
	}

	// The connection goes on. request fails on a reset of any stream.
	h.request(t, 3)
}

// CVE-2023-45288's class: a header block that goes on in CONTINUATION
// frames, every field of it stored, held as much memory as the client
// cared to send for as long as the block stayed open. An indexed field is
// one byte on the wire for a dynamic-table entry of up to about 4 KB, and
// a field may declare a length it never ends. Past the cap nothing is
// stored, and once the block runs past twice the cap the connection is
// closed with a GOAWAY: the request is never served, and the server stops
// decoding. The flood here is 24 CONTINUATION frames; the indexed one
// sends 1 KiB in each, a sixteenth of the 16 KiB a frame may carry, so
// that without a bound it holds about 100 MB, not 1.5 GB.
func TestContinuationFloodIsBounded(t *testing.T) {
	big := strings.Repeat("b", 4000)

	t.Run("indexed fields", func(t *testing.T) {
		fields, _ := getFields("/")
		headers := bytes.Join(append(fields, literal(true, "x-big", big)), nil)
		testContinuationFlood(t, headers, bytes.Repeat([]byte{0xbe}, 1<<10))
	})
	t.Run("a field that never ends", func(t *testing.T) {
		fields, _ := getFields("/")
		headers := bytes.Join(append(fields, []byte{0x00}), nil)
		headers = appendString(headers, []byte("x-big"), false)
		headers = appendInt(append(headers, 0), 7, 1<<20)
		testContinuationFlood(t, headers, bytes.Repeat([]byte{'a'}, 16384))
	})
}

func testContinuationFlood(t *testing.T, headers, continuation []byte) {
	const flood = 24

	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))
	before := liveHeap()

	wrote := make(chan struct{})
	go func() {
		defer close(wrote)

		// The block never ends. Once the server has gone away, the
		// writes fail.
		err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{StreamID: 1, BlockFragment: headers, EndStream: true})
		for i := 0; err == nil && i < flood; i++ {
			err = h.fr.WriteContinuation(1, false, continuation)
		}
	}()

	var goAway *xhttp2.GoAwayFrame
	var readErr error
	for goAway == nil && readErr == nil {
		var f xhttp2.Frame
		f, readErr = h.fr.ReadFrame()
		switch f := f.(type) {
		case *xhttp2.GoAwayFrame:
			goAway = f
		case *xhttp2.HeadersFrame:
			t.Errorf("stream %d answered", f.StreamID)
		}
	}
	<-wrote

	held := liveHeap() - before
	t.Logf("held after the flood: %d KiB", held>>10)
	if held > 1<<20 {
		t.Errorf("the open header block holds %d KiB", held>>10)
	}
	if goAway == nil {
		t.Fatalf("no GOAWAY (%v): the server is still taking the header block", readErr)
	}
	if goAway.ErrCode != xhttp2.ErrCodeProtocol || goAway.LastStreamID != 1 ||
		!strings.Contains(string(goAway.DebugData()), "header block too large") {
		t.Fatalf("GOAWAY(last_stream=%d, %s: %q), want GOAWAY(last_stream=1, PROTOCOL_ERROR)",
			goAway.LastStreamID, goAway.ErrCode, goAway.DebugData())
	}
	if n := atomic.LoadInt32(&served); n != 0 {
		t.Fatalf("the handler saw %d requests, want none", n)
	}

	_, err := h.fr.ReadFrame()
	var ne net.Error
	if err == nil || errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("the connection is still open after the GOAWAY (%v)", err)
	}
}

// RFC 9113 §4.3 and §6.10: a header block is one run of frames. A frame
// other than a CONTINUATION of its stream inside it, and a CONTINUATION
// outside one, is a connection PROTOCOL_ERROR. A PING or a PRIORITY of
// another stream inside a block used to be taken as any other, and a
// CONTINUATION after a block that had ended was decoded into the request.
func TestHeaderBlockIsOneRunOfFrames(t *testing.T) {
	fields, _ := getFields("/")
	block := bytes.Join(fields, nil)

	for _, tc := range []struct {
		name  string
		write func(fr *xhttp2.Framer) error
	}{
		{"PING inside a block", func(fr *xhttp2.Framer) error {
			if err := fr.WriteHeaders(xhttp2.HeadersFrameParam{StreamID: 1, BlockFragment: block[:3], EndStream: true}); err != nil {
				return err
			}
			if err := fr.WritePing(false, [8]byte{}); err != nil {
				return err
			}
			return fr.WriteContinuation(1, true, block[3:])
		}},
		{"PRIORITY of another stream inside a block", func(fr *xhttp2.Framer) error {
			if err := fr.WriteHeaders(xhttp2.HeadersFrameParam{StreamID: 1, BlockFragment: block[:3], EndStream: true}); err != nil {
				return err
			}
			if err := fr.WritePriority(3, xhttp2.PriorityParam{Weight: 15}); err != nil {
				return err
			}
			return fr.WriteContinuation(1, true, block[3:])
		}},
		{"CONTINUATION after a block ended", func(fr *xhttp2.Framer) error {
			if err := fr.WriteHeaders(xhttp2.HeadersFrameParam{StreamID: 1, BlockFragment: block, EndHeaders: true}); err != nil {
				return err
			}
			return fr.WriteRawFrame(xhttp2.FrameContinuation, xhttp2.FlagContinuationEndHeaders|xhttp2.FlagHeadersEndStream, 1,
				literal(false, "x-after", "1"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var served int32
			h := dialHandshake(t, headerListServer(t, ServerConfig{}, &served))

			if err := tc.write(h.fr); err != nil {
				t.Fatal(err)
			}

			for {
				f, err := h.fr.ReadFrame()
				if err != nil {
					t.Fatalf("no GOAWAY: %v", err)
				}
				if ga, ok := f.(*xhttp2.GoAwayFrame); ok {
					if ga.ErrCode != xhttp2.ErrCodeProtocol {
						t.Fatalf("GOAWAY %s: %q, want PROTOCOL_ERROR", ga.ErrCode, ga.DebugData())
					}
					break
				}
			}
			if n := atomic.LoadInt32(&served); n != 0 {
				t.Fatalf("the handler saw %d requests, want none", n)
			}
		})
	}
}
