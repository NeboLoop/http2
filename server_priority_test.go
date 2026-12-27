package http2

import (
	"runtime"
	"testing"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// answering serves a server that answers every request "ok" once its body
// is in.
func answering(t *testing.T) *fasthttputil.InmemoryListener {
	t.Helper()

	cnf := ServerConfig{MaxConcurrentStreams: 100}
	cnf.defaults()

	return serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBodyString("ok") },
		},
		cnf: cnf,
	}, "")
}

// request sends a request on stream id and reads until its answer ends. It
// fails unless the answer is a 200 and nothing resets a stream or the
// connection first.
func (h *handshake) request(t *testing.T, id uint32) {
	t.Helper()

	h.open(t, id)
	if err := h.fr.WriteData(id, true, nil); err != nil {
		t.Fatal(err)
	}
	if h.fr.ReadMetaHeaders == nil {
		h.fr.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	}

	status := ""
	for ended := false; !ended; {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch f := f.(type) {
		case *xhttp2.RSTStreamFrame:
			t.Fatalf("stream %d reset with %s", f.StreamID, f.ErrCode)
		case *xhttp2.GoAwayFrame:
			t.Fatalf("GOAWAY %s: %q", f.ErrCode, f.DebugData())
		case *xhttp2.MetaHeadersFrame:
			if f.StreamID == id {
				status = f.PseudoValue("status")
				ended = f.StreamEnded()
			}
		case *xhttp2.DataFrame:
			ended = f.StreamID == id && f.StreamEnded()
		}
	}
	if status != "200" {
		t.Fatalf("stream %d answered %q, want 200", id, status)
	}
}

// liveHeap is the heap still in use once a collection has run (twice:
// what sync.Pools hold goes with the second).
func liveHeap() int64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	return int64(ms.HeapAlloc)
}

// A flood of PRIORITY frames on idle streams holds nothing on the
// connection, and the connection still serves. Each such frame, about 14
// bytes on the wire, used to make a stream and a pooled request ctx that
// nothing closed, timed or counted against the stream limit, for as long
// as the connection lived.
func TestPriorityOnIdleStreamsHoldsNothing(t *testing.T) {
	const flood = 10000

	h := dialHandshake(t, answering(t))
	before := liveHeap()
	for i := uint32(0); i < flood; i++ {
		if err := h.fr.WritePriority(3+2*i, xhttp2.PriorityParam{Weight: 15}); err != nil {
			t.Fatal(err)
		}
	}
	// Answered only once the server has taken every frame before it.
	h.request(t, 1)

	if held := liveHeap() - before; held > 1<<20 {
		t.Fatalf("%d PRIORITY frames on idle streams hold %d KiB (%d bytes each)",
			flood, held>>10, held/flood)
	}
}

// A request on a stream a PRIORITY frame named while it was idle is served
// as any other, and so are the requests after it.
func TestRequestAfterPriorityOnTheSameStream(t *testing.T) {
	h := dialHandshake(t, answering(t))

	for id := uint32(1); id <= 7; id += 2 {
		dep := uint32(0)
		if id > 1 {
			dep = id - 2
		}
		if err := h.fr.WritePriority(id, xhttp2.PriorityParam{StreamDep: dep, Weight: 15}); err != nil {
			t.Fatal(err)
		}
		h.request(t, id)
	}
	h.request(t, 9)
}

// A PRIORITY frame opens no stream, so it does not move where a
// connection's lower stream limit starts to hold: a PRIORITY on the
// highest stream ID before the client's ACK used to keep the connection at
// the server's 100 for its whole life.
func TestPriorityBeforeTheAckDoesNotKeepTheServersLimit(t *testing.T) {
	rc := dialUnacked(t, limitedConnServer(t))

	if err := rc.fr.WritePriority(1<<31-1, xhttp2.PriorityParam{Weight: 15}); err != nil {
		t.Fatal(err)
	}
	refused, _ := rc.read(t)
	wantRefused(t, refused)
	if err := rc.fr.WriteSettingsAck(); err != nil {
		t.Fatal(err)
	}

	rc.openRange(t, 1, 5)
	refused, _ = rc.read(t)
	wantRefused(t, refused, 5)
}
