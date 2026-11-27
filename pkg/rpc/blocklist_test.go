package rpc

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hernanihf/get-torrent-client/pkg/engine"
)

func TestRPCBlocklistSessionSettingsAndUpdate(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("Range:1.2.3.4-1.2.3.10\nSingle:9.9.9.9\n"))
	}))
	defer ts.Close()

	eng := engine.NewEngine(t.TempDir(), 0)
	eng.ConfigDir = t.TempDir()
	s := NewServer("test-session", eng)

	// 1. Initially blocklist is disabled and size 0
	res := s.dispatch(Request{
		Method: "session-get",
		Arguments: map[string]any{
			"fields": []any{"blocklist-enabled", "blocklist-url", "blocklist-size"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-get failed: %s", res.Result)
	}
	if enabled, _ := res.Arguments["blocklist-enabled"].(bool); enabled {
		t.Errorf("expected blocklist-enabled=false")
	}
	if size, _ := res.Arguments["blocklist-size"].(int); size != 0 {
		t.Errorf("expected blocklist-size=0, got %v", size)
	}

	// 2. Set blocklist-url and blocklist-enabled
	res = s.dispatch(Request{
		Method: "session-set",
		Arguments: map[string]any{
			"blocklist-enabled": true,
			"blocklist-url":     ts.URL,
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-set failed: %s", res.Result)
	}

	if !eng.BlocklistEnabled() {
		t.Errorf("expected engine.BlocklistEnabled() == true")
	}
	if eng.BlocklistURL() != ts.URL {
		t.Errorf("expected engine.BlocklistURL() == %s, got %s", ts.URL, eng.BlocklistURL())
	}

	// 3. Trigger blocklist-update
	res = s.dispatch(Request{
		Method: "blocklist-update",
	})
	if res.Result != "success" {
		t.Fatalf("blocklist-update failed: %s", res.Result)
	}
	if sz, ok := res.Arguments["blocklist-size"].(int); !ok || sz != 2 {
		t.Errorf("expected blocklist-size 2 in response, got %v", res.Arguments["blocklist-size"])
	}

	// 4. Verify IP blocking in engine
	if !eng.IsIPBlocked(net.ParseIP("1.2.3.5")) {
		t.Errorf("expected 1.2.3.5 to be blocked")
	}
	if !eng.IsIPBlocked(net.ParseIP("9.9.9.9")) {
		t.Errorf("expected 9.9.9.9 to be blocked")
	}
	if eng.IsIPBlocked(net.ParseIP("1.2.3.11")) {
		t.Errorf("expected 1.2.3.11 NOT to be blocked")
	}

	// 5. Check session-get reports updated size
	res = s.dispatch(Request{
		Method: "session-get",
		Arguments: map[string]any{
			"fields": []any{"blocklist-size", "blocklist-enabled"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-get failed: %s", res.Result)
	}
	if sz, _ := res.Arguments["blocklist-size"].(int); sz != 2 {
		t.Errorf("expected blocklist-size=2, got %v", sz)
	}
}
