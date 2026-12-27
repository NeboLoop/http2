package http2

import (
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
)

// deadlineHandler reads its streamed body the way a proxy that times a body
// by its progress does: before every Read it moves the body's read deadline
// to idle from now. It answers the bytes read, or 408 when a Read waited past
// the deadline.
func deadlineHandler(idle time.Duration) fasthttp.RequestHandler {
	return func(ctx *fasthttp.RequestCtx) {
		body := ctx.RequestBodyStream()
		d, ok := body.(interface{ SetReadDeadline(time.Time) error })
		if !ok {
			ctx.Error("the streamed body has no read deadline", fasthttp.StatusInternalServerError)
			return
		}
		buf := make([]byte, 4096)
		var n int64
		for {
			_ = d.SetReadDeadline(time.Now().Add(idle))
			k, err := body.Read(buf)
			n += int64(k)
			if err == io.EOF {
				break
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				ctx.Error("the body stopped arriving", fasthttp.StatusRequestTimeout)
				return
			}
			if err != nil {
				ctx.Error(err.Error(), fasthttp.StatusBadRequest)
				return
			}
		}
		ctx.SetBodyString(strconv.FormatInt(n, 10))
	}
}

// TestHandlerTimesItsStreamedBody: a handler that sets its streamed body's
// read deadline times the body itself, the way net/http's
// ResponseController.SetReadDeadline overrides http.Server.ReadTimeout. A
// body that keeps arriving goes on past the server's ReadTimeout; a Read
// that waits past the handler's deadline fails with os.ErrDeadlineExceeded,
// and the handler's answer reaches the client.
func TestHandlerTimesItsStreamedBody(t *testing.T) {
	const serverTimeout = 300 * time.Millisecond
	const idle = time.Second

	c := startH2(t, &fasthttp.Server{
		Handler:           deadlineHandler(idle),
		StreamRequestBody: true,
		ReadTimeout:       serverTimeout,
	}, ServerConfig{})

	t.Run("moving body outlasts the server's ReadTimeout", func(t *testing.T) {
		// ~1 s of upload, a chunk every 50 ms: over three times the
		// server's ReadTimeout, never idle near the handler's deadline.
		body := &slowBody{left: 20 * 1024, tick: 50 * time.Millisecond}
		req, _ := http.NewRequest("POST", "http://localhost/upload", body)
		req.ContentLength = int64(body.left)
		res, err := c.Do(req)
		if err != nil {
			t.Fatalf("a body still arriving was cut: %v", err)
		}
		got, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if res.StatusCode != http.StatusOK || string(got) != strconv.Itoa(20*1024) {
			t.Fatalf("status %d, body %q; want 200 and %d", res.StatusCode, got, 20*1024)
		}
	})

	t.Run("stalled body fails at the handler's deadline", func(t *testing.T) {
		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		go func() { _, _ = pw.Write(make([]byte, 4096)) }()

		req, _ := http.NewRequest("POST", "http://localhost/upload", pr)
		req.ContentLength = 1 << 20
		start := time.Now()
		res, err := c.Do(req)
		took := time.Since(start)
		if err != nil {
			t.Fatalf("no answer from the handler after %v: %v", took, err)
		}
		_ = res.Body.Close()
		if res.StatusCode != http.StatusRequestTimeout {
			t.Fatalf("status %d after %v, want 408", res.StatusCode, took)
		}
		if took < idle {
			t.Fatalf("cut after %v, before the handler's %v deadline", took, idle)
		}
	})
}

// TestHeaderBlockCutAtReadTimeoutWithStreamedBodies: a header block that
// never ends is still the server's to time when bodies stream: its stream is
// reset at ReadTimeout. (Unchanged behavior, kept by the handler-timed body.)
func TestHeaderBlockCutAtReadTimeoutWithStreamedBodies(t *testing.T) {
	s := &Server{
		s: &fasthttp.Server{
			Handler:           deadlineHandler(time.Minute),
			StreamRequestBody: true,
			ReadTimeout:       300 * time.Millisecond,
		},
	}

	c, ln, err := getConn(s)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer ln.Close()

	c.writeFrame(makeHeaders(3, c.enc, false, false, map[string]string{
		string(StringAuthority): "localhost",
		string(StringMethod):    "POST",
		string(StringPath):      "/upload",
		string(StringScheme):    "https",
	}))

	start := time.Now()
	fr, err := c.readNext()
	if err != nil {
		t.Fatal(err)
	}
	if fr.Stream() != 3 || fr.Type() != FrameResetStream {
		t.Fatalf("got %s on stream %d, want RST_STREAM on stream 3", fr.Type(), fr.Stream())
	}
	if code := fr.Body().(*RstStream).Code(); code != StreamCanceled {
		t.Fatalf("reset with %s, want %s", code, StreamCanceled)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("header block cut after %v, want about the 300ms ReadTimeout", took)
	}
}
