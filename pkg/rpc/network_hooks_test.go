package rpc

import (
	"path/filepath"
	"testing"

	"github.com/hernanihf/get-torrent-client/pkg/engine"
)

func TestRPCSessionIncompleteDirScriptsAndNetworkFlags(t *testing.T) {
	eng := engine.NewEngine(t.TempDir(), 0)
	eng.ConfigDir = t.TempDir()
	defer eng.Close()
	s := NewServer("test-session", eng)

	incDir := filepath.Join(t.TempDir(), "inc")
	res := s.dispatch(Request{
		Method: "session-set",
		Arguments: map[string]any{
			"incomplete-dir":                       incDir,
			"incomplete-dir-enabled":               true,
			"script-torrent-added-enabled":         true,
			"script-torrent-added-filename":        "/tmp/added.sh",
			"script-torrent-done-enabled":          true,
			"script-torrent-done-filename":         "/tmp/done.sh",
			"script-torrent-done-seeding-enabled":  true,
			"script-torrent-done-seeding-filename": "/tmp/seed.sh",
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-set failed: %s", res.Result)
	}

	res = s.dispatch(Request{
		Method: "session-get",
		Arguments: map[string]any{
			"fields": []any{
				"incomplete-dir", "incomplete-dir-enabled",
				"script-torrent-added-enabled", "script-torrent-added-filename",
				"script-torrent-done-enabled", "script-torrent-done-filename",
				"script-torrent-done-seeding-enabled", "script-torrent-done-seeding-filename",
			},
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-get failed: %s", res.Result)
	}
	if res.Arguments["incomplete-dir"] != incDir || res.Arguments["incomplete-dir-enabled"] != true ||
		res.Arguments["script-torrent-added-filename"] != "/tmp/added.sh" ||
		res.Arguments["script-torrent-done-filename"] != "/tmp/done.sh" ||
		res.Arguments["script-torrent-done-seeding-filename"] != "/tmp/seed.sh" {
		t.Errorf("unexpected session-get result: %+v", res.Arguments)
	}
}
