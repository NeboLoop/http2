package http2

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/valyala/fasthttp"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// headerDumpServer serves every request with its method, URI and header
// fields, one "name: value" a line, names in lower case.
func headerDumpServer(t *testing.T) *handshake {
	t.Helper()

	cnf := ServerConfig{}
	cnf.defaults()

	ln := serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) {
				var b strings.Builder
				fmt.Fprintf(&b, "%s %s\n", ctx.Method(), ctx.RequestURI())
				ctx.Request.Header.VisitAll(func(k, v []byte) {
					fmt.Fprintf(&b, "%s: %s\n", bytes.ToLower(k), v)
				})
				ctx.SetBodyString(b.String())
			},
		},
		cnf: cnf,
	}, "")

	return dialHandshake(t, ln)
}

// fragmentBlocks are two header blocks as x/net's encoder writes them for
// two requests in a row, and the header fields of each. The first starts
// with a dynamic table size update (the encoder's table is set to 2,048)
// and holds every integer that runs past its prefix: the update (5-bit
// prefix), a name index of 63 (6-bit), a static name index of 23 in a
// never-indexed field (4-bit), and string lengths of 127 or more (7-bit).
// It also holds a 64-byte value that is not Huffman-coded under a new name
// with incremental indexing: its length byte, 0x40, is the representation
// byte. The second block names most of the first's fields by their index
// in the dynamic table.
func fragmentBlocks(t *testing.T) (blocks [2][]byte, fields [2][]hpack.HeaderField) {
	t.Helper()

	cookie := "session=" + strings.Repeat("dGhlIHF1aWNrIGJyb3duIGZveCBqdW1wcw", 5) + "; theme=dark"
	fields[0] = []hpack.HeaderField{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "api.example.com"},
		{Name: ":path", Value: "/v1/items?page=2&sort=desc"},
		{Name: "user-agent", Value: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"},
		{Name: "accept", Value: "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"},
		{Name: "accept-encoding", Value: "gzip, deflate, br"},
		{Name: "accept-language", Value: "en-US,en;q=0.9"},
		{Name: "cookie", Value: cookie},
		{Name: "authorization", Value: "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U", Sensitive: true},
		{Name: "x-api-key", Value: "9f86d081884c7d659a2feaa0c55ad015", Sensitive: true},
		{Name: "x-trace", Value: "1"},
		{Name: "x-span", Value: "2"},
		{Name: "x-trace", Value: "3"},
		{Name: "x-64", Value: strings.Repeat("Z", 64)},
		{Name: "x-request-id", Value: "4f9c2a1e-8b7d-4e3f-9a6b-1c2d3e4f5a6b"},
		{Name: "content-type", Value: "application/json"},
	}
	fields[1] = []hpack.HeaderField{
		{Name: ":method", Value: "GET"},
		{Name: ":scheme", Value: "https"},
		{Name: ":authority", Value: "api.example.com"},
		{Name: ":path", Value: "/v1/items?page=3"},
		{Name: "cookie", Value: cookie},
		{Name: "x-trace", Value: "3"},
		{Name: "x-64", Value: strings.Repeat("Z", 64)},
		{Name: "x-after", Value: "ok"},
	}

	var buf bytes.Buffer
	enc := hpack.NewEncoder(&buf)
	enc.SetMaxDynamicTableSize(2048)
	for i, fs := range fields {
		buf.Reset()
		for _, f := range fs {
			if err := enc.WriteField(f); err != nil {
				t.Fatal(err)
			}
		}
		blocks[i] = append([]byte(nil), buf.Bytes()...)
	}

	for _, want := range [][]byte{
		{0x3f, 0xe1, 0x0f},             // the size update, 2,048
		{0x7f, 0x00, 0x01, '3'},        // x-trace: 3, name index 63
		{0x1f, 0x08},                   // authorization, never indexed
		[]byte("\x40\x04x-64\x40ZZZZ"), // x-64, its value's length 0x40
	} {
		if !bytes.Contains(blocks[0], want) {
			t.Fatalf("the first block lacks % x: % x", want, blocks[0])
		}
	}

	return blocks, fields
}

// dumpOf is what headerDumpServer answers for a request of fields.
func dumpOf(fields []hpack.HeaderField) []string {
	var lines []string
	for _, f := range fields {
		if !strings.HasPrefix(f.Name, ":") {
			lines = append(lines, f.Name+": "+f.Value)
		}
	}
	return lines
}

// RFC 9113 §4.3: a header block may be cut into frames at any byte, and the
// decoder takes the fragments as one block. x/net's client cuts a block at
// the frame size wherever that falls. The first block is cut once at every
// byte, from an empty HEADERS fragment to an empty CONTINUATION, and must
// decode to the same fields as when it is sent whole. A second block on the
// same connection, which names those fields by index, shows the dynamic
// table stayed in step. A cut inside an integer used to panic the decoder
// (the connection closed without a GOAWAY), a cut right after a field's
// first byte was a COMPRESSION_ERROR, and the 64-byte value was misparsed.
func TestHeaderBlockCutAtEveryByte(t *testing.T) {
	blocks, fields := fragmentBlocks(t)

	send := func(t *testing.T, frags [][]byte) (first, second string) {
		h := headerDumpServer(t)

		err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
			StreamID: 1, BlockFragment: frags[0], EndStream: true, EndHeaders: len(frags) == 1,
		})
		for i := 1; err == nil && i < len(frags); i++ {
			err = h.fr.WriteContinuation(1, i == len(frags)-1, frags[i])
		}
		if err != nil {
			t.Fatal(err)
		}
		status, first := h.response(t, 1)
		if status != "200" {
			t.Fatalf("stream 1 answered %s %q", status, first)
		}

		if err := h.fr.WriteHeaders(xhttp2.HeadersFrameParam{
			StreamID: 3, BlockFragment: blocks[1], EndStream: true, EndHeaders: true,
		}); err != nil {
			t.Fatal(err)
		}
		status, second = h.response(t, 3)
		if status != "200" {
			t.Fatalf("stream 3 answered %s %q", status, second)
		}

		return first, second
	}

	wholeFirst, wholeSecond := send(t, [][]byte{blocks[0]})
	for i, dump := range []string{wholeFirst, wholeSecond} {
		for _, line := range dumpOf(fields[i]) {
			if !strings.Contains(dump, "\n"+line+"\n") {
				t.Fatalf("request %d, sent whole, lacks %q:\n%s", i+1, line, dump)
			}
		}
	}

	t.Logf("the first block is %d bytes", len(blocks[0]))
	for cut := 0; cut <= len(blocks[0]); cut++ {
		first, second := send(t, [][]byte{blocks[0][:cut], blocks[0][cut:]})
		if first != wholeFirst || second != wholeSecond {
			t.Fatalf("cut at byte %d:\n%s%s\nwant\n%s%s", cut, first, second, wholeFirst, wholeSecond)
		}
	}

	// Every byte a frame of its own: a field cut many times over.
	var frags [][]byte
	for i := range blocks[0] {
		frags = append(frags, blocks[0][i:i+1])
	}
	if first, second := send(t, frags); first != wholeFirst || second != wholeSecond {
		t.Fatalf("one byte a frame:\n%s%s\nwant\n%s%s", first, second, wholeFirst, wholeSecond)
	}
}

// Stream.previousHeaderBytes holds a field that a frame boundary cut until
// the rest of it arrives, so one long field grows it to that field's
// length. Once the block has ended, the stream keeps at most
// keptFragmentCap of it, not the long field's buffer for the life of its
// request.
func TestLongFieldBufferIsNotKept(t *testing.T) {
	sc := &serverConn{}
	sc.dec.Reset()
	sc.st.Reset()
	sc.st.SetMaxHeaderListSize(headerListCap)

	strm := NewStream(1, 0)
	sc.createStream(nil, FrameHeaders, strm)
	defer releaseStream(strm)

	const long = 16 << 10
	fields, _ := getFields("/")
	block := append(bytes.Join(fields, nil), literal(false, "x-long", strings.Repeat("v", long))...)

	// The HEADERS frame ends one byte short of the long field's end.
	h := AcquireFrame(FrameHeaders).(*Headers)
	h.SetHeaders(block[:len(block)-1])
	fr := AcquireFrameHeader()
	defer ReleaseFrameHeader(fr)
	fr.SetStream(1)
	fr.SetBody(h)
	fr.SetFlags(FlagEndStream)
	if err := sc.handleFrame(strm, fr); err != nil {
		t.Fatal(err)
	}
	if n := len(strm.previousHeaderBytes); n <= keptFragmentCap {
		t.Fatalf("the cut field holds %d bytes, want more than %d", n, keptFragmentCap)
	}

	// As handleStreams leaves a stream after its HEADERS frame.
	strm.SetState(StreamStateOpen)

	c := AcquireFrame(FrameContinuation).(*Continuation)
	c.SetHeader(block[len(block)-1:])
	cfr := AcquireFrameHeader()
	defer ReleaseFrameHeader(cfr)
	cfr.SetStream(1)
	cfr.SetBody(c)
	cfr.SetFlags(FlagEndHeaders)
	if err := sc.handleFrame(strm, cfr); err != nil {
		t.Fatal(err)
	}

	if !strm.headersFinished || len(strm.ctx.Request.Header.Peek("x-long")) != long {
		t.Fatalf("the block did not end with the long field whole (%d bytes)",
			len(strm.ctx.Request.Header.Peek("x-long")))
	}
	if n := cap(strm.previousHeaderBytes); n > keptFragmentCap {
		t.Fatalf("the stream keeps a %d-byte buffer after its block ended, want at most %d", n, keptFragmentCap)
	}
}
