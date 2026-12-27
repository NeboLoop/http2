package http2

import (
	"errors"
	"testing"
	"time"
)

// A body that ends, fails or is closed stops its deadline timer, and a
// deadline set after that arms none: no Read waits for DATA any more, and an
// armed timer held the body and its whole connection until the deadline
// (a connection's loop fails its open bodies, it never Closes them).
func TestBodyDeadlineTimerStopsWhenTheBodyCanNoLongerWait(t *testing.T) {
	ends := map[string]func(b *requestBody){
		"finish": func(b *requestBody) { b.finish() },
		"fail":   func(b *requestBody) { b.fail(errors.New("connection closed")) },
		"close":  func(b *requestBody) { _ = b.Close() },
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			b := newRequestBody(&serverConn{maxWindow: 1 << 16}, 1, 1<<16, -1)
			_ = b.SetReadDeadline(time.Now().Add(time.Hour))
			end(b)
			if b.wake.Stop() {
				t.Fatal("the deadline timer was still armed after the body ended")
			}
			_ = b.SetReadDeadline(time.Now().Add(time.Hour))
			if b.wake.Stop() {
				t.Fatal("a deadline set after the body ended armed the timer")
			}
		})
	}
}
