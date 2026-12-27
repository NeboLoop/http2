package http2

import (
	"sync/atomic"
	"testing"
	"time"
)

// A connection's idle timer stays stopped once close() has run. It used to
// be re-armed after close (a request head still queued when the reader
// ended, or closeIdleConn already firing), and closeIdleConn re-arms itself
// while activeStreams > 0, which a connection whose loop ended with streams
// open never brings to 0: the armed timer then kept the closed connection,
// its buffers and its streams in memory for good.
func TestIdleTimerStaysStoppedAfterClose(t *testing.T) {
	var fires atomic.Int32
	sc := &serverConn{maxIdleTime: 5 * time.Millisecond, maxRequestTimer: time.NewTimer(time.Hour)}
	sc.maxIdleTimer = time.AfterFunc(time.Hour, func() {
		fires.Add(1)
		sc.closeIdleConn()
	})
	atomic.StoreInt32(&sc.activeStreams, 1) // a stream the ended loop never closed

	sc.close()
	sc.closeIdleConn() // the idle callback running as close() stopped it

	time.Sleep(60 * time.Millisecond)
	if n := fires.Load(); n != 0 {
		t.Fatalf("the idle timer fired %d times after close: the closed connection is held", n)
	}
}
