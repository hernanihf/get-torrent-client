package engine

import (
	"context"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"
)

// runTorrentScript executes a configured Transmission lifecycle script asynchronously.
func (e *Engine) runTorrentScript(enabled bool, scriptPath string, t *ManagedTorrent) {
	if !enabled || strings.TrimSpace(scriptPath) == "" || t == nil {
		return
	}
	resolved := ExpandPath(strings.TrimSpace(scriptPath))
	st := t.Status()

	e.bg.Add(1)
	go func() {
		defer e.bg.Done()
		ctx, cancel := context.WithTimeout(e.ctx, 60*time.Second)
		defer cancel()

		cmd := exec.CommandContext(ctx, resolved)
		cmd.Env = append(os.Environ(),
			"TR_APP_VERSION=4.0.6",
			"TR_TIME_LOCALTIME="+time.Now().Format(time.RFC1123),
			fmt.Sprintf("TR_TORRENT_ID=%d", st.ID),
			"TR_TORRENT_NAME="+st.Name,
			"TR_TORRENT_DIR="+st.DownloadDir,
			"TR_TORRENT_HASH="+hex.EncodeToString(st.InfoHash[:]),
			"TR_TORRENT_LABELS="+strings.Join(st.Labels, ","),
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			log.Printf("[Engine] Script %q for torrent %d failed: %v (%s)", resolved, st.ID, err, strings.TrimSpace(string(out)))
		}
	}()
}

// RunAddedScript invokes the configured script-torrent-added hook if enabled.
func (e *Engine) RunAddedScript(t *ManagedTorrent) {
	st := e.Settings()
	e.runTorrentScript(st.ScriptAddedEnabled, st.ScriptAddedFilename, t)
}

// onDownloadComplete handles post-completion hooks: moving from incomplete-dir,
// running script-torrent-done, and launching security scan.
func (e *Engine) onDownloadComplete(t *ManagedTorrent) {
	t.mu.RLock()
	targetDir := t.TargetDownloadDir
	curDir := t.DownloadDir
	t.mu.RUnlock()

	if targetDir != "" && targetDir != curDir {
		if err := e.SetLocation(t.ID, targetDir, true); err != nil {
			log.Printf("[Engine] Moving completed torrent %d from incomplete-dir failed: %v", t.ID, err)
		} else {
			t.mu.Lock()
			t.TargetDownloadDir = ""
			t.mu.Unlock()
			_ = e.SaveState()
		}
	}

	st := e.Settings()
	e.runTorrentScript(st.ScriptDoneEnabled, st.ScriptDoneFilename, t)
	e.ScanTorrent(t)
}
