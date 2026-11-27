package blocklist

import (
	"bytes"
	"compress/gzip"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestBlocklistParsingAndMatching(t *testing.T) {
	raw := `
# Comment line
// Another comment
Bad Range 1:192.168.1.1-192.168.1.10
Single IP:10.0.0.1
172.16.0.0/24
2001:db8::/32
`
	bl := New()
	count, err := bl.LoadReader(bytes.NewReader([]byte(raw)))
	if err != nil {
		t.Fatalf("LoadReader failed: %v", err)
	}

	if count != 4 {
		t.Fatalf("expected 4 rules, got %d", count)
	}

	tests := []struct {
		ip      string
		blocked bool
	}{
		{"192.168.1.0", false},
		{"192.168.1.1", true},
		{"192.168.1.5", true},
		{"192.168.1.10", true},
		{"192.168.1.11", false},
		{"10.0.0.1", true},
		{"10.0.0.2", false},
		{"172.16.0.100", true},
		{"172.16.1.1", false},
		{"2001:db8::1", true},
		{"2001:db9::1", false},
		{"8.8.8.8", false},
	}

	for _, tc := range tests {
		ip := net.ParseIP(tc.ip)
		if got := bl.IsBlocked(ip); got != tc.blocked {
			t.Errorf("IsBlocked(%s) = %v, want %v", tc.ip, got, tc.blocked)
		}
	}
}

func TestGzipBlocklist(t *testing.T) {
	data := "Blocked:1.2.3.4-1.2.3.10\n"
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write([]byte(data)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	_ = gw.Close()

	bl := New()
	count, err := bl.LoadReader(&buf)
	if err != nil {
		t.Fatalf("LoadReader gzip failed: %v", err)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
	if !bl.IsBlocked(net.ParseIP("1.2.3.5")) {
		t.Errorf("expected 1.2.3.5 to be blocked")
	}
}

func TestDownloadAndPersist(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("Evil:11.22.33.0-11.22.33.255\n"))
	}))
	defer ts.Close()

	tmpDir := t.TempDir()
	dst := filepath.Join(tmpDir, "blocklist.bin")

	bl := New()
	count, err := bl.Download(context.Background(), ts.URL, dst)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}
	if !bl.IsBlocked(net.ParseIP("11.22.33.44")) {
		t.Errorf("expected 11.22.33.44 to be blocked")
	}

	// Verify file was written
	if _, err := os.Stat(dst); err != nil {
		t.Errorf("expected file to exist at %s: %v", dst, err)
	}

	// Test reload from file
	bl2 := New()
	count2, err := bl2.LoadFile(dst)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	if count2 != 1 {
		t.Errorf("count2 = %d, want 1", count2)
	}
}
