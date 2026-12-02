package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
)

func newTestTorrentWithID(id int, pos int, name string) *ManagedTorrent {
	var hash [20]byte
	copy(hash[:], fmt.Sprintf("hash-%015d", id))
	return &ManagedTorrent{
		ID:            id,
		QueuePosition: pos,
		Meta: &metainfo.TorrentMeta{
			Name:     name,
			InfoHash: hash,
			Announce: "http://127.0.0.1:1/announce",
		},
		State:         StateStopped,
		reannounce:    make(chan struct{}, 1),
		discoveryWake: make(chan struct{}, 1),
		rechoke:       make(chan struct{}, 1),
	}
}

func TestQueueMoveOperations(t *testing.T) {
	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()

	// Create 5 mock torrents
	for i := 1; i <= 5; i++ {
		mt := newTestTorrentWithID(i, i-1, fmt.Sprintf("torrent-%d", i))
		eng.torrents[mt.Meta.InfoHash] = mt
	}

	assertPositions := func(expected []int, op string) {
		t.Helper()
		ordered := eng.compactQueuePositionsLocked()
		if len(ordered) != len(expected) {
			t.Fatalf("[%s] expected %d torrents, got %d", op, len(expected), len(ordered))
		}
		for i, mt := range ordered {
			if mt.ID != expected[i] {
				t.Errorf("[%s] at index %d: expected ID %d, got %d", op, i, expected[i], mt.ID)
			}
			if mt.QueuePosition != i {
				t.Errorf("[%s] at index %d: expected QueuePosition %d, got %d", op, i, i, mt.QueuePosition)
			}
		}
	}

	// Initial: [1, 2, 3, 4, 5]
	assertPositions([]int{1, 2, 3, 4, 5}, "initial")

	// Move ID 4 to top -> [4, 1, 2, 3, 5]
	eng.QueueMoveTop([]int{4})
	assertPositions([]int{4, 1, 2, 3, 5}, "move 4 top")

	// Move multiple to top: IDs [3, 5] -> [3, 5, 4, 1, 2]
	eng.QueueMoveTop([]int{3, 5})
	assertPositions([]int{3, 5, 4, 1, 2}, "move 3,5 top")

	// Move ID 3 to bottom -> [5, 4, 1, 2, 3]
	eng.QueueMoveBottom([]int{3})
	assertPositions([]int{5, 4, 1, 2, 3}, "move 3 bottom")

	// Move ID 2 up -> [5, 4, 2, 1, 3]
	eng.QueueMoveUp([]int{2})
	assertPositions([]int{5, 4, 2, 1, 3}, "move 2 up")

	// Move ID 5 up (already top) -> [5, 4, 2, 1, 3] (no change)
	eng.QueueMoveUp([]int{5})
	assertPositions([]int{5, 4, 2, 1, 3}, "move 5 up (at top)")

	// Move ID 2 down -> [5, 4, 1, 2, 3]
	eng.QueueMoveDown([]int{2})
	assertPositions([]int{5, 4, 1, 2, 3}, "move 2 down")

	// Move ID 3 down (already bottom) -> [5, 4, 1, 2, 3] (no change)
	eng.QueueMoveDown([]int{3})
	assertPositions([]int{5, 4, 1, 2, 3}, "move 3 down (at bottom)")

	// SetQueuePosition: move ID 1 to position 0 -> [1, 5, 4, 2, 3]
	eng.SetQueuePosition(1, 0)
	assertPositions([]int{1, 5, 4, 2, 3}, "set 1 to pos 0")

	// SetQueuePosition: move ID 1 to position 4 (end) -> [5, 4, 2, 3, 1]
	eng.SetQueuePosition(1, 4)
	assertPositions([]int{5, 4, 2, 3, 1}, "set 1 to pos 4")
}

func TestDownloadQueueLimits(t *testing.T) {
	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()
	eng.DownloadQueueEnabled = true
	eng.DownloadQueueSize = 2

	// Add 4 mock downloading torrents
	var torrents []*ManagedTorrent
	for i := 1; i <= 4; i++ {
		mt := newTestTorrentWithID(i, i-1, fmt.Sprintf("dl-%d", i))
		mt.wantsToRun = true
		mt.stopChan = make(chan struct{})
		torrents = append(torrents, mt)
		eng.torrents[mt.Meta.InfoHash] = mt
	}

	eng.ReconcileQueue()

	// Torrent 1 & 2 should be Downloading, 3 & 4 should be Queued
	for i, mt := range torrents {
		st := mt.Status()
		if i < 2 {
			if st.State != StateDownloading {
				t.Errorf("torrent %d: expected StateDownloading, got %s", mt.ID, st.State)
			}
		} else {
			if st.State != StateQueued {
				t.Errorf("torrent %d: expected StateQueued, got %s", mt.ID, st.State)
			}
			if st.QueuedSeed {
				t.Errorf("torrent %d: expected QueuedSeed=false", mt.ID)
			}
		}
	}

	// Move torrent 4 to top -> positions: 4 (0), 1 (1), 2 (2), 3 (3)
	// Torrents 4 and 1 should now be Downloading, 2 and 3 Queued!
	eng.QueueMoveTop([]int{4})

	if st := torrents[3].Status(); st.State != StateDownloading { // ID 4
		t.Errorf("torrent 4 after move-top: expected StateDownloading, got %s", st.State)
	}
	if st := torrents[0].Status(); st.State != StateDownloading { // ID 1
		t.Errorf("torrent 1 after move-top: expected StateDownloading, got %s", st.State)
	}
	if st := torrents[1].Status(); st.State != StateQueued { // ID 2
		t.Errorf("torrent 2 after move-top: expected StateQueued, got %s", st.State)
	}
	if st := torrents[2].Status(); st.State != StateQueued { // ID 3
		t.Errorf("torrent 3 after move-top: expected StateQueued, got %s", st.State)
	}
}

func TestQueueStalledExemption(t *testing.T) {
	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()
	eng.DownloadQueueEnabled = true
	eng.DownloadQueueSize = 1
	eng.QueueStalledEnabled = true
	eng.QueueStalledMinutes = 10

	// Torrent 1: wantsToRun, but stalled 15m ago
	t1 := newTestTorrentWithID(1, 0, "stalled")
	t1.wantsToRun = true
	t1.startDate = time.Now().Add(-20 * time.Minute)
	t1.activityDate = time.Now().Add(-15 * time.Minute)
	t1.stopChan = make(chan struct{})
	eng.torrents[t1.Meta.InfoHash] = t1

	// Torrent 2: wantsToRun, active
	t2 := newTestTorrentWithID(2, 1, "active")
	t2.wantsToRun = true
	t2.startDate = time.Now()
	t2.stopChan = make(chan struct{})
	eng.torrents[t2.Meta.InfoHash] = t2

	eng.ReconcileQueue()

	// Both should run because t1 is stalled and does not block the download queue limit!
	if st := t1.Status(); st.State != StateDownloading {
		t.Errorf("t1 stalled: expected StateDownloading, got %s", st.State)
	}
	if st := t2.Status(); st.State != StateDownloading {
		t.Errorf("t2 active: expected StateDownloading, got %s", st.State)
	}
}
