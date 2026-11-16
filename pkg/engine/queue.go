package engine

import (
	"sort"
	"time"
)

// sortedByQueue returns all managed torrents sorted by their QueuePosition.
func (e *Engine) sortedByQueue() []*ManagedTorrent {
	torrents := make([]*ManagedTorrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		torrents = append(torrents, t)
	}
	sort.Slice(torrents, func(i, j int) bool {
		ti, tj := torrents[i], torrents[j]
		ti.mu.RLock()
		pi, idi := ti.QueuePosition, ti.ID
		ti.mu.RUnlock()
		tj.mu.RLock()
		pj, idj := tj.QueuePosition, tj.ID
		tj.mu.RUnlock()
		if pi != pj {
			return pi < pj
		}
		return idi < idj
	})
	return torrents
}

// compactQueuePositionsLocked renumbers torrent queue positions contiguously from 0 to N-1.
// Caller holds e.mu.
func (e *Engine) compactQueuePositionsLocked() []*ManagedTorrent {
	ordered := e.sortedByQueue()
	for i, t := range ordered {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}
	return ordered
}

// isTorrentStalledLocked returns true if a torrent has seen no activity for QueueStalledMinutes.
// Caller holds t.mu.
func (e *Engine) isTorrentStalledLocked(t *ManagedTorrent) bool {
	if !e.QueueStalledEnabled || e.QueueStalledMinutes <= 0 {
		return false
	}
	stalledDur := time.Duration(e.QueueStalledMinutes) * time.Minute
	now := time.Now()
	refDate := t.startDate
	if !t.activityDate.IsZero() {
		refDate = t.activityDate
	}
	if refDate.IsZero() {
		return false
	}
	return now.Sub(refDate) > stalledDur
}

// startManagedTorrentLocked starts a torrent if it is not already downloading, seeding, or checking.
// Caller holds e.mu and t.mu.
func (e *Engine) startManagedTorrentLocked(t *ManagedTorrent) {
	if t.State == StateDownloading || t.State == StateSeeding {
		return
	}
	if t.State == StateChecking {
		t.restartAfter = true
		return
	}

	if t.PieceManager != nil && t.PieceManager.IsDone() {
		t.setStateLocked(StateSeeding)
	} else {
		t.setStateLocked(StateDownloading)
	}
	t.QueuedSeed = false
	t.startDate = time.Now()
	t.LastError = ""
	t.sendCompleted = false
	t.finished = false
	t.timing = e.timing
	t.runGen++
	gen := t.runGen
	t.stopChan = make(chan struct{})
	stop := t.stopChan

	go e.runTorrent(t, stop, gen)
	go e.runChoker(t, stop)
	go e.runSeedLimits(t, stop)
}

// deactivateTorrentLocked halts active peer connections of t and puts it into StateQueued.
// Caller holds e.mu and t.mu.
func (e *Engine) deactivateTorrentLocked(t *ManagedTorrent, asSeed bool) {
	if t.State != StateDownloading && t.State != StateSeeding {
		t.setStateLocked(StateQueued)
		t.QueuedSeed = asSeed
		return
	}

	t.setStateLocked(StateQueued)
	t.QueuedSeed = asSeed

	select {
	case <-t.stopChan:
	default:
		close(t.stopChan)
	}

	for _, c := range t.activeConns {
		_ = c.Close()
	}
	t.activeConns = nil
	t.ActivePeers = 0
	stopped := t.stoppedAnnouncesLocked()

	go e.sendStopped(t, stopped)
}

// ReconcileQueue recalculates queue positions and activates/queues torrents based on queue limits.
func (e *Engine) ReconcileQueue() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.reconcileQueueLocked()
}

// reconcileQueueLocked applies download and seed queue limits. Caller holds e.mu.
func (e *Engine) reconcileQueueLocked() {
	ordered := e.compactQueuePositionsLocked()

	// 1. Process downloads
	activeDownloads := 0
	for _, t := range ordered {
		t.mu.Lock()
		isDone := t.PieceManager != nil && t.PieceManager.IsDone()
		if isDone || !t.wantsToRun || t.State == StateChecking {
			t.mu.Unlock()
			continue
		}

		canRun := false
		if t.bypassQueue || !e.DownloadQueueEnabled {
			canRun = true
		} else {
			stalled := e.isTorrentStalledLocked(t)
			if stalled && e.QueueStalledEnabled {
				canRun = true
			} else if activeDownloads < e.DownloadQueueSize {
				canRun = true
				activeDownloads++
			}
		}

		if canRun {
			e.startManagedTorrentLocked(t)
		} else {
			e.deactivateTorrentLocked(t, false)
		}
		t.mu.Unlock()
	}

	// 2. Process seeds
	activeSeeds := 0
	for _, t := range ordered {
		t.mu.Lock()
		isDone := t.PieceManager != nil && t.PieceManager.IsDone()
		if !isDone || !t.wantsToRun || t.State == StateChecking {
			t.mu.Unlock()
			continue
		}

		canRun := false
		if t.bypassQueue || !e.SeedQueueEnabled {
			canRun = true
		} else {
			stalled := e.isTorrentStalledLocked(t)
			if stalled && e.QueueStalledEnabled {
				canRun = true
			} else if activeSeeds < e.SeedQueueSize {
				canRun = true
				activeSeeds++
			}
		}

		if canRun {
			e.startManagedTorrentLocked(t)
		} else {
			e.deactivateTorrentLocked(t, true)
		}
		t.mu.Unlock()
	}
}

// QueueMoveTop moves the specified torrents to the top of the queue (positions 0, 1, ...).
func (e *Engine) QueueMoveTop(ids []int) {
	if len(ids) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	idMap := make(map[int]bool, len(ids))
	for _, id := range ids {
		idMap[id] = true
	}

	ordered := e.compactQueuePositionsLocked()
	var top []*ManagedTorrent
	var rest []*ManagedTorrent

	for _, t := range ordered {
		if idMap[t.ID] {
			top = append(top, t)
		} else {
			rest = append(rest, t)
		}
	}

	combined := append(top, rest...)
	for i, t := range combined {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}

	e.reconcileQueueLocked()
}

// QueueMoveBottom moves the specified torrents to the bottom of the queue.
func (e *Engine) QueueMoveBottom(ids []int) {
	if len(ids) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	idMap := make(map[int]bool, len(ids))
	for _, id := range ids {
		idMap[id] = true
	}

	ordered := e.compactQueuePositionsLocked()
	var bottom []*ManagedTorrent
	var rest []*ManagedTorrent

	for _, t := range ordered {
		if idMap[t.ID] {
			bottom = append(bottom, t)
		} else {
			rest = append(rest, t)
		}
	}

	combined := append(rest, bottom...)
	for i, t := range combined {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}

	e.reconcileQueueLocked()
}

// QueueMoveUp moves each selected torrent one step earlier in the queue.
func (e *Engine) QueueMoveUp(ids []int) {
	if len(ids) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	idMap := make(map[int]bool, len(ids))
	for _, id := range ids {
		idMap[id] = true
	}

	ordered := e.compactQueuePositionsLocked()
	for i := 0; i < len(ordered); i++ {
		if idMap[ordered[i].ID] {
			if i > 0 && !idMap[ordered[i-1].ID] {
				ordered[i], ordered[i-1] = ordered[i-1], ordered[i]
			}
		}
	}

	for i, t := range ordered {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}

	e.reconcileQueueLocked()
}

// QueueMoveDown moves each selected torrent one step later in the queue.
func (e *Engine) QueueMoveDown(ids []int) {
	if len(ids) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	idMap := make(map[int]bool, len(ids))
	for _, id := range ids {
		idMap[id] = true
	}

	ordered := e.compactQueuePositionsLocked()
	for i := len(ordered) - 1; i >= 0; i-- {
		if idMap[ordered[i].ID] {
			if i < len(ordered)-1 && !idMap[ordered[i+1].ID] {
				ordered[i], ordered[i+1] = ordered[i+1], ordered[i]
			}
		}
	}

	for i, t := range ordered {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}

	e.reconcileQueueLocked()
}

// SetQueuePosition places a torrent at targetPos, shifting intervening items.
func (e *Engine) SetQueuePosition(id int, targetPos int) {
	e.mu.Lock()
	defer e.mu.Unlock()

	ordered := e.compactQueuePositionsLocked()
	n := len(ordered)
	if n == 0 {
		return
	}
	if targetPos < 0 {
		targetPos = 0
	}
	if targetPos >= n {
		targetPos = n - 1
	}

	curIdx := -1
	for i, t := range ordered {
		if t.ID == id {
			curIdx = i
			break
		}
	}
	if curIdx == -1 || curIdx == targetPos {
		return
	}

	target := ordered[curIdx]
	// Remove from curIdx
	ordered = append(ordered[:curIdx], ordered[curIdx+1:]...)
	// Insert at targetPos
	result := make([]*ManagedTorrent, 0, n)
	result = append(result, ordered[:targetPos]...)
	result = append(result, target)
	result = append(result, ordered[targetPos:]...)

	for i, t := range result {
		t.mu.Lock()
		t.QueuePosition = i
		t.mu.Unlock()
	}

	e.reconcileQueueLocked()
}
