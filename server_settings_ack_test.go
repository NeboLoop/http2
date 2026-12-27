package http2

import (
	"bytes"
	"errors"
	"net"
	"testing"
	"time"

	xhttp2 "golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// TestStreamsBeforeTheSettingsAckAreNotRefused: a connection served with a
// lower stream limit than the server's (ConfigForConn) refuses no stream
// the client opened before it acknowledged the server's SETTINGS: until
// then the client cannot know the limit (RFC 9113 §6.5.3; its initial value
// is unlimited, §6.5.2), and a strict client that sends its requests with
// its preface is refused for nothing. Once the client has acknowledged,
// the limit holds. Before, the third stream the client opened with its
// preface was refused with REFUSED_STREAM.
func TestStreamsBeforeTheSettingsAckAreNotRefused(t *testing.T) {
	upload := &ServerConfig{MaxConcurrentStreams: 2, MaxWindowSize: 4 << 20}
	s := parked(t, ServerConfig{
		MaxConcurrentStreams: 100,
		ConfigForConn:        func(net.Conn) *ServerConfig { return upload },
	})
	ln := serveNamed(t, s, "up")

	c, err := ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Write([]byte(xhttp2.ClientPreface)); err != nil {
		t.Fatal(err)
	}
	h := &handshake{fr: xhttp2.NewFramer(c, c), hb: &bytes.Buffer{}}
	h.enc = hpack.NewEncoder(h.hb)
	if err := h.fr.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	// A strict client: four requests with its preface, before it has read
	// a byte of the server's, then the ACK once it has the server's
	// SETTINGS (which may reach the server before it has opened them all).
	for id := uint32(1); id <= 7; id += 2 {
		h.open(t, id)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		if rst, ok := f.(*xhttp2.RSTStreamFrame); ok {
			t.Fatalf("stream %d reset with %s before the client acknowledged the server's SETTINGS", rst.StreamID, rst.ErrCode)
		}
		if st, ok := f.(*xhttp2.SettingsFrame); ok && !st.IsAck() {
			if n, _ := st.Value(xhttp2.SettingMaxConcurrentStreams); n != 2 {
				t.Fatalf("MAX_CONCURRENT_STREAMS %d, want 2", n)
			}
			break
		}
	}
	if err := h.fr.WriteSettingsAck(); err != nil {
		t.Fatal(err)
	}

	// None of the four is refused.
	for {
		_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		f, err := h.fr.ReadFrame()
		var to interface{ Timeout() bool }
		if errors.As(err, &to) && to.Timeout() {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if rst, ok := f.(*xhttp2.RSTStreamFrame); ok {
			t.Fatalf("stream %d, opened before the client's ACK, reset with %s", rst.StreamID, rst.ErrCode)
		}
	}

	// Acknowledged: the connection's limit of 2 holds for a new stream.
	h.open(t, 9)
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, err := h.fr.ReadFrame()
		if err != nil {
			t.Fatalf("stream 9 was not refused past the limit once SETTINGS were acknowledged: %v", err)
		}
		if rst, ok := f.(*xhttp2.RSTStreamFrame); ok {
			if rst.StreamID != 9 || rst.ErrCode != xhttp2.ErrCodeRefusedStream {
				t.Fatalf("stream %d reset with %s, want stream 9 refused", rst.StreamID, rst.ErrCode)
			}
			return
		}
	}
}
