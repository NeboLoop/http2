package http2

import (
	"testing"

	xhttp2 "golang.org/x/net/http2"
)

// ServerConfig.MaxHeaderListSize sets the cap: it is advertised, a header
// list of it is served and one a byte past it is answered 431.
func TestMaxHeaderListSizeIsConfigurable(t *testing.T) {
	const max = 8 << 10

	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{MaxHeaderListSize: max}, false, &served))

	if h.maxHeaderListSize != max {
		t.Fatalf("SETTINGS_MAX_HEADER_LIST_SIZE is %d, want %d", h.maxHeaderListSize, max)
	}

	h.writeBlock(t, 1, true, requestOfSize(t, max))
	if status, body := h.response(t, 1); status != "200" || body != "1000" {
		t.Fatalf("a header list of the cap answered %s %q, want 200 \"1000\"", status, body)
	}

	h.writeBlock(t, 3, true, requestOfSize(t, max+1))
	if status, _ := h.response(t, 3); status != "431" {
		t.Fatalf("a header list past the cap answered %s, want 431", status)
	}
}

// ServerConfig.MaxConnHeaderBytes sets what the requests open on a
// connection may hold of their header blocks: with 10,000, two held
// requests of 8 KiB are taken (the second while they hold 8,192), and the
// third is refused. By default it is 1 MiB.
func TestMaxConnHeaderBytesIsConfigurable(t *testing.T) {
	var cnf ServerConfig
	if cnf.defaults(); cnf.MaxConnHeaderBytes != 1<<20 {
		t.Fatalf("MaxConnHeaderBytes defaults to %d, want 1 MiB", cnf.MaxConnHeaderBytes)
	}

	ln, _ := holdServer(t, ServerConfig{MaxConnHeaderBytes: 10000})
	h := dialHandshake(t, ln)

	h.writeBlock(t, 1, true, requestOfSize(t, 8<<10))
	h.writeBlock(t, 3, true, requestOfSize(t, 8<<10))
	h.writeBlock(t, 5, true, requestOfSize(t, 8<<10))
	h.expectReset(t, 5, xhttp2.ErrCodeRefusedStream)
}
