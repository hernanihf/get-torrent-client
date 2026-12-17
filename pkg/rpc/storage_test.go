package rpc

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/hernanihf/get-torrent-client/pkg/bencode"
	"github.com/hernanihf/get-torrent-client/pkg/engine"
)

func TestRPCTorrentSetLocationAndRenamePath(t *testing.T) {
	tmpDir := t.TempDir()
	eng := engine.NewEngine(tmpDir, 0)
	eng.ConfigDir = t.TempDir()
	s := NewServer("test-session", eng)

	// Create test torrent
	metaBytes, err := bencode.Encode(map[string]any{
		"info": map[string]any{
			"name":         "test-storage.bin",
			"piece length": 16,
			"pieces":       string(make([]byte, 20)),
			"length":       16,
		},
	})
	if err != nil {
		t.Fatalf("bencode error: %v", err)
	}

	tor, err := eng.AddTorrentBytes(metaBytes)
	if err != nil {
		t.Fatalf("AddTorrentBytes error: %v", err)
	}

	// 1. Test torrent-set-location with move=true
	newDir := filepath.Join(tmpDir, "new_location")
	res := s.dispatch(Request{
		Method: "torrent-set-location",
		Arguments: map[string]any{
			"ids":      []any{tor.ID},
			"location": newDir,
			"move":     true,
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-set-location failed: %s", res.Result)
	}

	// Verify downloadDir was updated in torrent-get
	res = s.dispatch(Request{
		Method: "torrent-get",
		Arguments: map[string]any{
			"ids":    []any{tor.ID},
			"fields": []any{"downloadDir"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-get failed: %s", res.Result)
	}
	torrentsList := res.Arguments["torrents"].([]map[string]any)
	if len(torrentsList) != 1 {
		t.Fatalf("expected 1 torrent")
	}
	gotDir := torrentsList[0]["downloadDir"].(string)
	if gotDir != newDir {
		t.Errorf("got downloadDir=%s, want %s", gotDir, newDir)
	}

	// 2. Test torrent-rename-path
	res = s.dispatch(Request{
		Method: "torrent-rename-path",
		Arguments: map[string]any{
			"ids":  []any{tor.ID},
			"path": "test-storage.bin",
			"name": "renamed-storage.bin",
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-rename-path failed: %s", res.Result)
	}
	if res.Arguments["name"] != "renamed-storage.bin" {
		t.Errorf("expected name=renamed-storage.bin, got %v", res.Arguments["name"])
	}

	// Verify file exists at new path
	expectedFile := filepath.Join(newDir, "renamed-storage.bin")
	if _, err := os.Stat(expectedFile); err != nil {
		t.Errorf("expected renamed file to exist at %s: %v", expectedFile, err)
	}

	// Verify torrent-get "files" reflects the renamed path
	res = s.dispatch(Request{
		Method: "torrent-get",
		Arguments: map[string]any{
			"ids":    []any{tor.ID},
			"fields": []any{"files"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-get files failed: %s", res.Result)
	}
	files := res.Arguments["torrents"].([]map[string]any)[0]["files"].([]map[string]any)
	if len(files) != 1 || files[0]["name"] != "renamed-storage.bin" {
		t.Errorf("expected files[0].name = renamed-storage.bin, got %v", files)
	}
}

func TestRPCOpenDownloadDir(t *testing.T) {
	tmpDir := filepath.Join(t.TempDir(), "dl")
	eng := engine.NewEngine(tmpDir, 0)
	s := NewServer("test-session", eng)

	var openedDir string
	origOpen := openFolderFunc
	openFolderFunc = func(dir string) (bool, string, error) {
		openedDir = dir
		return true, "", nil
	}
	defer func() { openFolderFunc = origOpen }()

	res := s.dispatch(Request{Method: "open-download-dir"})
	if res.Result != "success" {
		t.Fatalf("open-download-dir failed: %s", res.Result)
	}
	if res.Arguments["opened"] != true || openedDir != tmpDir {
		t.Errorf("unexpected open-download-dir result: %+v (openedDir=%q)", res.Arguments, openedDir)
	}
	if _, err := os.Stat(tmpDir); err != nil {
		t.Errorf("expected download dir to be created: %v", err)
	}
}
