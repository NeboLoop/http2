package http2

import (
	"io"
	"log"
	"sync/atomic"
	"testing"
	"time"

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

// panicBody is a response body stream whose Read panics, as a proxy's body
// can when its backend side fails badly. Its Close is counted and closes
// closed.
type panicBody struct {
	closes atomic.Int32
	closed chan struct{}
}

func (b *panicBody) Read([]byte) (int, error) { panic("the body's Read panicked") }
func (b *panicBody) Close() error {
	if b.closes.Add(1) == 1 {
		close(b.closed)
	}
	return nil
}

// A response whose write panics has its body stream closed once the
// stream is released: the stream's request ctx is reset before it goes
// back to its pool. It used to go back as it was, and what the body gives
// back on its Close (a proxy's backend connection and its slot) stayed
// held until the pool handed the ctx to another request, or for good when
// the pool dropped it.
func TestResponseBodyClosedWhenItsWritePanics(t *testing.T) {
	body := &panicBody{closed: make(chan struct{})}
	cnf := ServerConfig{}
	cnf.defaults()
	h := dialHandshake(t, serveNamed(t, &Server{
		s: &fasthttp.Server{
			Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBodyStream(body, -1) },
			Logger:  log.New(io.Discard, "", 0),
		},
		cnf: cnf,
	}, ""))

	h.open(t, 1)
	if err := h.fr.WriteData(1, true, nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-body.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the body stream of a response whose write panicked was never closed")
	}
	time.Sleep(100 * time.Millisecond)
	if n := body.closes.Load(); n != 1 {
		t.Fatalf("the body stream was closed %d times, want once", n)
	}
}
