package engine

import (
	"errors"
	"fmt"
	"log"
	"path/filepath"
)

// SetLocation moves or sets the download directory of a torrent.
func (e *Engine) SetLocation(id int, location string, move bool) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}

	absLocation, err := filepath.Abs(ExpandPath(location))
	if err != nil {
		return fmt.Errorf("invalid path %s: %w", location, err)
	}

	t.mu.Lock()
	wasRunning := t.State == StateDownloading || t.State == StateSeeding
	store := t.Storage
	t.mu.Unlock()

	// If running, temporarily pause/stop to safely relocate files
	if wasRunning {
		_ = e.StopTorrent(id)
	}

	t.mu.Lock()
	if store != nil {
		if err := store.MoveLocation(absLocation, move); err != nil {
			t.mu.Unlock()
			log.Printf("[Engine] SetLocation failed for torrent %d: %v", id, err)
			return fmt.Errorf("relocating storage: %w", err)
		}
	}
	t.DownloadDir = absLocation
	name := t.Meta.Name
	t.mu.Unlock()

	log.Printf("[Engine] Relocated torrent %d (%q) to %s (move=%v)", id, name, absLocation, move)

	if wasRunning {
		_ = e.StartTorrent(id)
	}

	return nil
}

// RenamePath renames a file or directory within a torrent.
func (e *Engine) RenamePath(id int, oldPath, newName string) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}

	t.mu.Lock()
	store := t.Storage
	wasRunning := t.State == StateDownloading || t.State == StateSeeding
	t.mu.Unlock()

	if store == nil {
		return errors.New("torrent storage not initialized (metadata pending)")
	}

	if wasRunning {
		_ = e.StopTorrent(id)
	}

	t.mu.Lock()
	if err := store.RenamePath(oldPath, newName); err != nil {
		t.mu.Unlock()
		return fmt.Errorf("renaming path: %w", err)
	}
	name := t.Meta.Name
	t.mu.Unlock()

	log.Printf("[Engine] Renamed path in torrent %d (%q): %s -> %s", id, name, oldPath, newName)

	if wasRunning {
		_ = e.StartTorrent(id)
	}

	return nil
}
