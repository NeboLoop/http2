package http2

import "testing"

// ServerConfig.MaxHeaderListSize sets the cap: it is advertised, a header
// list of it is served and one a byte past it is answered 431.
func TestMaxHeaderListSizeIsConfigurable(t *testing.T) {
	const max = 8 << 10

	var served int32
	h := dialHandshake(t, headerListServer(t, ServerConfig{MaxHeaderListSize: max}, &served))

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
