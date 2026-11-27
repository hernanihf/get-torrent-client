package engine

import (
	"context"
	"fmt"
	"log"
	"net"
	"path/filepath"
)

// BlocklistURL returns the current blocklist URL.
func (e *Engine) BlocklistURL() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.blocklistURL
}

// BlocklistEnabled reports whether the blocklist is active.
func (e *Engine) BlocklistEnabled() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.blocklistEnabled
}

// BlocklistSize returns the number of blocked IP ranges.
func (e *Engine) BlocklistSize() int {
	if e.blocklist == nil {
		return 0
	}
	return e.blocklist.Count()
}

// IsIPBlocked reports whether the given IP is currently blocked by the blocklist.
func (e *Engine) IsIPBlocked(ip net.IP) bool {
	e.mu.RLock()
	enabled := e.blocklistEnabled
	bl := e.blocklist
	e.mu.RUnlock()

	if !enabled || bl == nil {
		return false
	}
	return bl.IsBlocked(ip)
}

// UpdateBlocklist downloads the blocklist from BlocklistURL and persists it to disk.
func (e *Engine) UpdateBlocklist() (int, error) {
	e.mu.RLock()
	url := e.blocklistURL
	configDir := e.ConfigDir
	bl := e.blocklist
	e.mu.RUnlock()

	if url == "" {
		return 0, fmt.Errorf("blocklist URL is empty")
	}
	if bl == nil {
		return 0, fmt.Errorf("blocklist subsystem is not initialized")
	}

	dstPath := ""
	if configDir != "" {
		dstPath = filepath.Join(configDir, "blocklist.bin")
	}

	count, err := bl.Download(context.Background(), url, dstPath)
	if err != nil {
		log.Printf("[Engine] Failed to update blocklist from %s: %v", url, err)
		return count, err
	}

	log.Printf("[Engine] Blocklist updated successfully: %d rules loaded", count)
	return count, nil
}

// loadBlocklist attempts to load an existing blocklist file from configDir.
func (e *Engine) loadBlocklist() {
	if e.blocklist == nil || e.ConfigDir == "" {
		return
	}
	path := filepath.Join(e.ConfigDir, "blocklist.bin")
	count, err := e.blocklist.LoadFile(path)
	if err == nil {
		log.Printf("[Engine] Loaded blocklist from %s (%d rules)", path, count)
	}
}
