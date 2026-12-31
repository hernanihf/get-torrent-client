package engine

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
)

func TestIncompleteDirMovesOnDownloadComplete(t *testing.T) {
	finalDir := filepath.Join(t.TempDir(), "final")
	incompleteDir := filepath.Join(t.TempDir(), "incomplete")

	eng := NewEngine(finalDir, 0)
	eng.ConfigDir = t.TempDir()
	defer eng.Close()
	eng.UpdateSettings(func(st *Settings) {
		st.IncompleteDir = incompleteDir
		st.IncompleteDirEnabled = true
	})

	meta, _ := metainfo.FromInfoBytes(buildTorrent(t, "movie.bin", make([]byte, 16384), 16384), nil)
	raw, _ := meta.Marshal()
	mt, err := eng.AddTorrentBytes(raw)
	if err != nil {
		t.Fatal(err)
	}

	if st := mt.Status(); st.DownloadDir != incompleteDir {
		t.Fatalf("expected initial DownloadDir=%q, got %q", incompleteDir, st.DownloadDir)
	}
	if _, err := os.Stat(filepath.Join(incompleteDir, "movie.bin")); err != nil {
		t.Fatalf("expected partial file in incompleteDir: %v", err)
	}

	// Simulate download completion hook
	eng.onDownloadComplete(mt)

	if st := mt.Status(); st.DownloadDir != finalDir {
		t.Errorf("expected final DownloadDir=%q after completion, got %q", finalDir, st.DownloadDir)
	}
	if _, err := os.Stat(filepath.Join(finalDir, "movie.bin")); err != nil {
		t.Errorf("expected completed file in finalDir: %v", err)
	}
}

func TestTorrentLifecycleScripts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script test requires POSIX sh")
	}

	outFile := filepath.Join(t.TempDir(), "hook.log")
	scriptPath := filepath.Join(t.TempDir(), "hook.sh")
	script := "#!/bin/sh\necho \"$TR_TORRENT_ID|$TR_TORRENT_NAME|$TR_TORRENT_LABELS\" >> \"" + outFile + "\"\n"
	if err := os.WriteFile(scriptPath, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}

	eng := NewEngine(t.TempDir(), 0)
	eng.ConfigDir = t.TempDir()
	defer eng.Close()
	eng.UpdateSettings(func(st *Settings) {
		st.ScriptAddedEnabled = true
		st.ScriptAddedFilename = scriptPath
		st.ScriptDoneEnabled = true
		st.ScriptDoneFilename = scriptPath
	})

	meta, _ := metainfo.FromInfoBytes(buildTorrent(t, "iso.bin", make([]byte, 16384), 16384), nil)
	raw, _ := meta.Marshal()
	mt, err := eng.AddTorrentBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	_ = eng.SetTorrentLabels(mt.ID, []string{"ubuntu", "linux"})
	eng.RunAddedScript(mt)
	eng.onDownloadComplete(mt)

	waitFor(t, 3*time.Second, "lifecycle scripts output", func() bool {
		b, err := os.ReadFile(outFile)
		if err != nil {
			return false
		}
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		return len(lines) >= 2
	})

	b, _ := os.ReadFile(outFile)
	if !strings.Contains(string(b), "1|iso.bin|ubuntu,linux") {
		t.Errorf("unexpected script output: %q", string(b))
	}
}
