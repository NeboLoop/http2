package http2

import (
	"errors"
	"io"
	"log"
	"net/http"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	xhttp2 "golang.org/x/net/http2"
)

// A response body that fails part-way reaches the client as a failed
// response, never as a complete one: the stream is reset (RFC 9113 §8.1).
// One of unknown length used to end with END_STREAM whatever its reader
// said, and one short of its length was never ended at all. A body read to
// its end is still whole.
func TestResponseCutShortIsAnErrorNeverEOF(t *testing.T) {
	const size = 700 << 10
	cut := errors.New("the backend went away")

	for _, tc := range []struct {
		name   string
		body   func() io.Reader
		length int
		whole  bool
	}{
		{"whole, unknown length", func() io.Reader { return &patternBody{left: size} }, -1, true},
		{"whole, known length", func() io.Reader { return &patternBody{left: size} }, size, true},
		{"empty, unknown length", func() io.Reader { return &patternBody{} }, -1, true},
		{"empty, known length", func() io.Reader { return &patternBody{} }, 0, true},
		{"fails, unknown length", func() io.Reader { return &patternBody{left: size, fail: cut} }, -1, false},
		{"fails, known length", func() io.Reader { return &patternBody{left: size, fail: cut} }, size, false},
		{"ends early, known length", func() io.Reader { return &patternBody{left: size / 3} }, size, false},
		{"panics", func() io.Reader { return &panicBody{closed: make(chan struct{})} }, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := startH2(t, &fasthttp.Server{
				Handler: func(ctx *fasthttp.RequestCtx) { ctx.SetBodyStream(tc.body(), tc.length) },
				Logger:  log.New(io.Discard, "", 0),
			}, ServerConfig{})
			client.Timeout = 5 * time.Second

			// Twice: the connection serves on after a cut response.
			for i := 0; i < 2; i++ {
				res, err := client.Get("http://localhost/app.css")
				var n int64
				if err == nil {
					n, err = io.Copy(io.Discard, res.Body)
					_ = res.Body.Close()
				}
				if tc.whole {
					if err != nil || res.StatusCode != http.StatusOK {
						t.Fatalf("a whole response failed after %d bytes: %v", n, err)
					}
					continue
				}
				var reset xhttp2.StreamError
				if !errors.As(err, &reset) || reset.Code != xhttp2.ErrCodeInternal {
					t.Fatalf("a cut response read as %d bytes and error %v, want the stream reset with INTERNAL_ERROR", n, err)
				}
			}
		})
	}
}
