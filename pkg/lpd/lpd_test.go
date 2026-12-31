package lpd

import (
	"testing"
)

func TestFormatAndParseMessage(t *testing.T) {
	var ih [20]byte
	for i := range ih {
		ih[i] = byte(i + 1)
	}

	raw := FormatMessage(6881, ih, "abc123")
	port, hashes, cookie, ok := ParseMessage(raw)
	if !ok {
		t.Fatalf("expected ParseMessage to succeed for:\n%s", string(raw))
	}
	if port != 6881 {
		t.Errorf("port = %d, want 6881", port)
	}
	if cookie != "abc123" {
		t.Errorf("cookie = %q, want abc123", cookie)
	}
	if len(hashes) != 1 || hashes[0] != ih {
		t.Errorf("hashes = %x, want %x", hashes, ih)
	}

	// Invalid / non-BT-SEARCH datagram
	if _, _, _, ok := ParseMessage([]byte("GET / HTTP/1.1\r\n\r\n")); ok {
		t.Errorf("expected HTTP GET to be rejected")
	}
	if _, _, _, ok := ParseMessage([]byte("BT-SEARCH * HTTP/1.1\r\nPort: 99999\r\nInfohash: 00\r\n\r\n")); ok {
		t.Errorf("expected invalid port/hash to be rejected")
	}
}
