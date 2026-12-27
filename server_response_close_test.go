package http2

import (
	"io"
	"sync/atomic"
	"testing"

	"github.com/valyala/fasthttp"
)

// closeCounter is a response body stream that counts its Close.
type closeCounter struct{ closed atomic.Int32 }

func (c *closeCounter) Read([]byte) (int, error) { return 0, io.EOF }
func (c *closeCounter) Close() error             { c.closed.Add(1); return nil }

// A response whose connection's writer has closed (the connection is going
// away) still has its body stream closed, at once, as a written one has. It
// used to be left open until the pooled request ctx was reset for another
// request, or for good when the pool dropped it, and what a handler gives
// back on the stream's Close (a proxy's backend connection and its slot)
// stayed held.
func TestResponseBodyClosedWhenTheWriterIsClosed(t *testing.T) {
	sc := &serverConn{writer: make(chan *FrameHeader, 1)}
	sc.enc.Reset()
	sc.closeWriter()

	body := &closeCounter{}
	ctx := &fasthttp.RequestCtx{}
	ctx.Response.SetBodyStream(body, -1)
	strm := NewStream(1, 65535)
	strm.SetData(ctx)

	sc.writeResponse(strm)
	if n := body.closed.Load(); n != 1 {
		t.Fatalf("the body stream was closed %d times, want once", n)
	}
	ctx.Response.Reset()
	if n := body.closed.Load(); n != 1 {
		t.Fatalf("closed %d times once the ctx is reset, want once", n)
	}
}
