package http2

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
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
// header, and counts in served the requests its handler sees. With
// streamed, the handler starts as soon as the headers end, before the body
// (fasthttp.Server.StreamRequestBody, as EdgeLB serves).
func headerListServer(t *testing.T, cnf ServerConfig, streamed bool, served *int32) *fasthttputil.InmemoryListener {
	t.Helper()

	cnf.defaults()

	return serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				atomic.AddInt32(served, 1)
				ctx.SetBodyString(strconv.Itoa(len(ctx.Request.Header.Peek("x-last"))))
			},
			MaxRequestBodySize: 1 << 10,
			StreamRequestBody:  streamed,
		},
		cnf: cnf,
	}, "")
}

// holdServer serves as headerListServer does, but holds every request that
// carries an x-last header until release is called (or the test ends).
func holdServer(t *testing.T, cnf ServerConfig) (ln *fasthttputil.InmemoryListener, release func()) {
	t.Helper()

	cnf.defaults()

	hold := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(hold) }) }
	t.Cleanup(release)

	return serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				last := ctx.Request.Header.Peek("x-last")
				if len(last) > 0 {
					<-hold
				}
				ctx.SetBodyString(strconv.Itoa(len(last)))
			},
		},
		cnf: cnf,
	}, ""), release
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
// is code. It fails too when the response of stream id ends first.
func (h *handshake) expectReset(t *testing.T, id uint32, code xhttp2.ErrCode) {
	t.Helper()

	if h.fr.ReadMetaHeaders == nil {
		h.fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	}

	status := ""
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
		case *xhttp2.MetaHeadersFrame:
			if f.StreamID == id {
				status = f.PseudoValue("status")
				if f.StreamEnded() {
					t.Fatalf("stream %d answered %s, want a reset with %s", id, status, code)
				}
			}
		case *xhttp2.DataFrame:
			if f.StreamID == id && f.StreamEnded() {
				t.Fatalf("stream %d answered %s, want a reset with %s", id, status, code)
			}
		}
	}
}

// RFC 9113 §6.5.2: the server's SETTINGS carry the most header list it
// takes in one header block, so a client knows not to send more.
func TestSettingsCarryMaxHeaderListSize(t *testing.T) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

	if h.maxHeaderListSize != headerListCap {
		t.Fatalf("SETTINGS_MAX_HEADER_LIST_SIZE is %d, want %d", h.maxHeaderListSize, headerListCap)
	}
}

// A header list of exactly the cap, in a HEADERS frame and four
// CONTINUATION frames, is served whole: its last field reaches the handler.
func TestHeaderListAtTheCapIsServed(t *testing.T) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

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
//
// The same holds when the handler starts as soon as the headers end
// (StreamRequestBody, as EdgeLB serves): the 431 takes the handler's place.
func TestHeaderListPastTheCapIs431(t *testing.T) {
	t.Run("request ended", func(t *testing.T) { testHeaderListPastTheCapIs431(t, false, false) })
	t.Run("body to follow", func(t *testing.T) { testHeaderListPastTheCapIs431(t, false, true) })
	t.Run("streamed", func(t *testing.T) {
		t.Run("request ended", func(t *testing.T) { testHeaderListPastTheCapIs431(t, true, false) })
		t.Run("body to follow", func(t *testing.T) { testHeaderListPastTheCapIs431(t, true, true) })
	})
}

func testHeaderListPastTheCapIs431(t *testing.T, streamed, body bool) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, streamed, &served))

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
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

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
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))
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
			h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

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

// fasthttp takes a cookie field apart as it is added, into one argsKV per
// ';'-separated pair, 56 bytes and an allocation each, whatever the pair's
// length. Counted at its bytes alone, a header list of 2-byte pairs
// ("a;a;...") stored about 30 times the cap. Each pair is now charged
// splitItemSize: a request whose list, so charged, is the cap is served,
// and one pair more is answered 431. A cookie entry of the dynamic table is
// charged each time an indexed field names it: 15 copies of a 4,058-byte
// cookie of 2-byte pairs are 61,440 bytes as RFC 7541 counts them, and
// about 2 MB as fasthttp stores them. That request used to be served.
func TestCookiePairsAreCharged(t *testing.T) {
	t.Run("pairs of a cookie field", func(t *testing.T) { testSplitItemsAreCharged(t, "cookie", ";") })

	t.Run("indexed copies of a cookie", func(t *testing.T) {
		var served int32
		h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

		// With its name and 32, the 4,058-byte cookie fills the dynamic
		// table's 4,096 bytes on its own.
		cookie := strings.Repeat("a;", 2029)
		fields, _ := getFields("/")
		h.writeBlock(t, 1, true, append(fields, literal(true, "cookie", cookie)))
		if status, _ := h.response(t, 1); status != "431" {
			t.Errorf("a cookie of 2,029 pairs answered %s, want 431", status)
		}

		// 0xbe is index 62, the cookie.
		fields, _ = getFields("/next")
		h.writeBlock(t, 3, true, append(fields, bytes.Repeat([]byte{0xbe}, 15)))
		if status, _ := h.response(t, 3); status != "431" {
			t.Errorf("15 indexed copies of it answered %s, want 431", status)
		}
		if n := atomic.LoadInt32(&served); n != 0 {
			t.Errorf("the handler saw %d requests, want none", n)
		}
	})
}

// fasthttp takes a trailer field apart as it is added too, into one item
// per ','-separated name: an argsKV and an allocation (v1.50), or a slice
// and an allocation (v1.69). Counted at its bytes alone, a header list of
// 2-byte names ("a,a,...") stored 17 to 37 times the cap, and 16 requests
// held on one connection about 18 to 39 MiB under the 1 MiB
// MaxConnHeaderBytes. Each name is now charged splitItemSize, as a cookie
// pair is: a request whose list, so charged, is the cap is served, and one
// name more is answered 431.
func TestTrailerNamesAreCharged(t *testing.T) {
	testSplitItemsAreCharged(t, "trailer", ",")
}

// testSplitItemsAreCharged sends a request with a name field of 1-byte
// items, separated by sep, and an x-fill field that brings its list, each
// item charged splitItemSize, to the cap: it is served. With one item more
// it is answered 431.
func testSplitItemsAreCharged(t *testing.T, name, sep string) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

	const items = 900
	fieldSize := func(items int) int {
		return len(name) + 2*items - 1 + 32 + items*splitItemSize
	}
	fields, size := getFields("/")
	fill := headerListCap - size - fieldSize(items) - (len("x-last") + 1000 + 32)

	request := func(items int) [][]byte {
		fs := append([][]byte(nil), fields...)
		fs = append(fs, literal(false, name, strings.TrimSuffix(strings.Repeat("a"+sep, items), sep)))
		fs = append(fs, literal(false, "x-fill", strings.Repeat("f", fill-len("x-fill")-32)))
		return append(fs, literal(true, "x-last", strings.Repeat("l", 1000)))
	}

	h.writeBlock(t, 1, true, request(items))
	if status, body := h.response(t, 1); status != "200" || body != "1000" {
		t.Fatalf("a header list of the cap, %d %s items charged, answered %s %q, want 200 \"1000\"",
			items, name, status, body)
	}

	h.writeBlock(t, 3, true, request(items+1))
	if status, _ := h.response(t, 3); status != "431" {
		t.Fatalf("one %s item past the cap (%d bytes as RFC 7541 counts the list) answered %s, want 431",
			name, headerListCap-items*splitItemSize+2, status)
	}
}

// RFC 9113 §8.1: a request's trailers are a header block of their own, and
// each block has the whole cap. A request whose headers are at the cap is
// served with 8 KiB of trailers. Trailers past the cap are answered 431, as
// headers past it are, when the handler has not started (a buffered body).
func TestTrailersHaveTheirOwnCount(t *testing.T) {
	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{}, false, &served))

	trailers := func(id uint32, block []byte) {
		t.Helper()

		if err := h.fr.WriteData(id, false, make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
		if err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
			StreamID: id, BlockFragment: block, EndStream: true, EndHeaders: true,
		}); err != nil {
			t.Fatal(err)
		}
	}

	h.writeBlock(t, 1, false, requestOfSize(t, headerListCap))
	trailers(1, literal(false, "x-trailer", strings.Repeat("t", 8<<10)))
	if status, body := h.response(t, 1); status != "200" || body != "1000" {
		t.Fatalf("headers at the cap and 8 KiB of trailers answered %s %q, want 200 \"1000\"", status, body)
	}

	// 0xbe is index 62, x-last of stream 1: 64 copies of it are 66,432
	// bytes.
	fields, _ := getFields("/next")
	h.writeBlock(t, 3, false, fields)
	trailers(3, bytes.Repeat([]byte{0xbe}, 64))
	if status, _ := h.response(t, 3); status != "431" {
		t.Fatalf("trailers past the cap answered %s, want 431", status)
	}
	if n := atomic.LoadInt32(&served); n != 1 {
		t.Fatalf("the handler saw %d requests, want 1", n)
	}
}

// RFC 9113 §4.3: the header block of a refused stream is decoded all the
// same, so the HPACK context stays in step, and it is held to the same
// bound as any other: past twice the cap, the connection closes with
// GOAWAY(PROTOCOL_ERROR).
func TestRefusedStreamHeaderBlockIsBounded(t *testing.T) {
	ln, _ := holdServer(t, ServerConfig{MaxConcurrentStreams: 1})
	h := dialHandshake(t, ln)

	// Stream 1, held, takes the one stream the connection may have open.
	h.writeBlock(t, 1, true, requestOfSize(t, 2<<10))

	// x-big is 4,037 bytes as an entry: 33 indexed copies of it are past
	// twice the cap.
	fields, _ := getFields("/")
	headers := bytes.Join(append(fields, literal(true, "x-big", strings.Repeat("b", 4000))), nil)
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)

		// The block never ends. Once the server has gone away, the
		// writes fail.
		err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{StreamID: 3, BlockFragment: headers, EndStream: true})
		for i := 0; err == nil && i < 24; i++ {
			err = h.fr.WriteContinuation(3, false, bytes.Repeat([]byte{0xbe}, 1<<10))
		}
	}()
	defer func() { <-wrote }()

	refused := false
	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatalf("no GOAWAY (refused: %v): %v", refused, err)
		}
		switch f := f.(type) {
		case *xhttp2.RSTStreamFrame:
			if f.StreamID != 3 || f.ErrCode != xhttp2.ErrCodeRefusedStream {
				t.Fatalf("stream %d reset with %s, want stream 3 with REFUSED_STREAM", f.StreamID, f.ErrCode)
			}
			refused = true
		case *xhttp2.GoAwayFrame:
			if !refused {
				t.Fatalf("GOAWAY %s: %q before stream 3 was refused", f.ErrCode, f.DebugData())
			}
			if f.ErrCode != xhttp2.ErrCodeProtocol || !strings.Contains(string(f.DebugData()), "header block too large") {
				t.Fatalf("GOAWAY %s: %q, want PROTOCOL_ERROR: header block too large", f.ErrCode, f.DebugData())
			}
			return
		}
	}
}

// The requests open on a connection hold at most about
// ServerConfig.MaxConnHeaderBytes of their header blocks, 1 MiB by default.
// Once they hold that much, a new stream is refused with REFUSED_STREAM,
// which clients retry, and once their responses have ended, new streams
// are served again. Without it, each of the 1,024 streams a connection may
// have open by default held a header list of up to the cap, 64 MiB in all.
func TestOpenRequestsHeaderBytesAreBounded(t *testing.T) {
	ln, release := holdServer(t, ServerConfig{})
	h := dialHandshake(t, ln)

	// 16 requests at the cap, held: 1 MiB.
	const held = 16
	for i := uint32(0); i < held; i++ {
		h.writeBlock(t, 1+2*i, true, requestOfSize(t, headerListCap))
	}

	fields, _ := getFields("/")
	h.writeBlock(t, 1+2*held, true, fields)
	h.expectReset(t, 1+2*held, xhttp2.ErrCodeRefusedStream)

	release()
	for ended := 0; ended < held; {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.GoAwayFrame:
			t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
		case *xhttp2.RSTStreamFrame:
			t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
		case *xhttp2.MetaHeadersFrame:
			if f.StreamEnded() {
				ended++
			}
		case *xhttp2.DataFrame:
			if f.StreamEnded() {
				ended++
			}
		}
	}

	h.writeBlock(t, 3+2*held, true, fields)
	if status, body := h.response(t, 3+2*held); status != "200" || body != "0" {
		t.Fatalf("a request after the held ones ended answered %s %q, want 200 \"0\"", status, body)
	}
}

// With buffered bodies, a request's handler starts once its trailers are
// in, so they are stored, and they count against MaxConnHeaderBytes with
// its headers. An indexed field is one byte on the wire for an entry of up
// to the dynamic table's size: trailers of x-last and 15 copies of a
// 4,037-byte entry are 16 bytes past x-last, and 60,594 bytes as counted.
// Trailers that would take the open requests past the budget are not
// stored, and their request is answered 431, so the open requests stay
// under it and a new stream is served. They used to be stored all the
// same: the trailers of 200 such requests, 20,400 bytes on the wire, held
// 12.4 MiB on one connection, and a new stream was refused.
func TestBufferedTrailersAreBounded(t *testing.T) {
	ln, release := holdServer(t, ServerConfig{})
	h := dialHandshake(t, ln)

	// Stream 1 makes x-big, 4,037 bytes as an entry, the newest entry of
	// the dynamic table: index 62, 0xbe. It has no x-last, so it is not
	// held.
	fields, size := getFields("/")
	h.writeBlock(t, 1, true, append(fields, literal(true, "x-big", strings.Repeat("b", 4000))))
	if status, _ := h.response(t, 1); status != "200" {
		t.Fatalf("stream 1 answered %s, want 200", status)
	}

	// n requests' headers, then their trailers. The trailers of the first
	// fit requests come to less than the budget with the headers of all n:
	// they are stored, and x-last holds those requests. The rest would take
	// the open requests past it. Then a request with no x-last.
	const n = 20
	trailers := append(literal(false, "x-last", "l"), bytes.Repeat([]byte{0xbe}, 15)...)
	cost := len("x-last") + 1 + 32 + 15*(len("x-big")+4000+32)
	fit := (defaultMaxConnHeaderBytes - n*size) / cost
	id := func(i int) uint32 { return uint32(3 + 2*i) }

	for i := 0; i < n; i++ {
		h.writeBlock(t, id(i), false, fields)
	}
	for i := 0; i < n; i++ {
		if err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
			StreamID: id(i), BlockFragment: trailers, EndStream: true, EndHeaders: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.writeBlock(t, id(n), true, fields)

	h.fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	status := map[uint32]string{}
	ended := map[uint32]bool{}
	read := func(want int) {
		t.Helper()

		for len(ended) < want {
			f, err := h.fr.ReadFrame()
			if err != nil {
				t.Fatalf("%d of %d responses ended (%v): %v", len(ended), want, status, err)
			}
			switch f := f.(type) {
			case *xhttp2.GoAwayFrame:
				t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
			case *xhttp2.RSTStreamFrame:
				if f.StreamID == id(n) {
					t.Fatalf("the request after the trailers was reset with %s: the open requests hold the budget (answered: %v)",
						f.ErrCode, status)
				}
				t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
			case *xhttp2.MetaHeadersFrame:
				status[f.StreamID] = f.PseudoValue("status")
				ended[f.StreamID] = f.StreamEnded()
			case *xhttp2.DataFrame:
				if f.StreamEnded() {
					ended[f.StreamID] = true
				}
			}
		}
	}

	read(n - fit + 1)
	for i := fit; i < n; i++ {
		if status[id(i)] != "431" {
			t.Fatalf("the trailers of request %d of %d, past the budget, answered %q, want 431 (answered: %v)",
				i+1, n, status[id(i)], status)
		}
	}
	if status[id(n)] != "200" {
		t.Fatalf("the request after the trailers answered %q, want 200 (answered: %v)", status[id(n)], status)
	}

	release()
	read(n + 1)
	for i := 0; i < fit; i++ {
		if status[id(i)] != "200" {
			t.Fatalf("request %d of %d, its trailers within the budget, answered %q, want 200", i+1, n, status[id(i)])
		}
	}
}
