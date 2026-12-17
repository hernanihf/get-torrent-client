package engine

import (
	"net"
	"testing"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
	"github.com/hernanihf/get-torrent-client/pkg/peer"
	"github.com/hernanihf/get-torrent-client/pkg/storage"
)

func TestExpirePendingReleasesStalledBlockRequests(t *testing.T) {
	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()
	eng.timing.blockTimeout = 50 * time.Millisecond

	meta, err := metainfo.FromInfoBytes(buildTorrent(t, "timeout.bin", make([]byte, 64*16384), 16384), nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewStorage(t.TempDir(), meta)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := storage.NewPieceManager(meta, store)

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	// Drain requests written by peerSession so net.Pipe doesn't block
	go func() {
		buf := make([]byte, 256)
		for {
			if _, err := c2.Read(buf); err != nil {
				return
			}
		}
	}()

	now := time.Now()
	onlyPiece0 := make(peer.Bitfield, 8)
	onlyPiece0[0] = 0x80
	pConn := &peer.Conn{
		Conn:     c1,
		Bitfield: onlyPiece0,
	}
	s := &peerSession{
		e:       eng,
		conn:    pConn,
		addr:    "127.0.0.1:9999",
		pm:      pm,
		pending: make(map[blockKey]time.Time),
		now:     func() time.Time { return now },
	}

	s.requestBlocks()
	if len(s.pending) != 1 {
		t.Fatalf("expected 1 pending block, got %d", len(s.pending))
	}

	// Before timeout, another peer with only piece 0 cannot request the same block
	if _, ok := pm.NextRequest(onlyPiece0); ok {
		t.Fatalf("expected block to remain reserved before timeout")
	}

	// Advance clock past blockTimeout and run expirePending
	now = now.Add(60 * time.Millisecond)
	s.expirePending()

	if len(s.pending) != 0 {
		t.Fatalf("expected pending to be empty after timeout, got %d", len(s.pending))
	}
	if _, ok := pm.NextRequest(onlyPiece0); !ok {
		t.Fatalf("expected block to be available for another peer after timeout")
	}
}

func TestSendFailureReleasesBlockAndClosesConn(t *testing.T) {
	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()

	meta, err := metainfo.FromInfoBytes(buildTorrent(t, "closed.bin", make([]byte, 16384), 16384), nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.NewStorage(t.TempDir(), meta)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	pm := storage.NewPieceManager(meta, store)

	c1, c2 := net.Pipe()
	_ = c2.Close() // Force immediate write failure

	s := &peerSession{
		e:       eng,
		conn:    &peer.Conn{Conn: c1, Bitfield: peer.Bitfield{0x80}},
		addr:    "127.0.0.1:8888",
		pm:      pm,
		pending: make(map[blockKey]time.Time),
		now:     time.Now,
	}

	s.requestBlocks()
	if len(s.pending) != 0 {
		t.Fatalf("expected no pending blocks after write failure, got %d", len(s.pending))
	}
	if _, ok := pm.NextRequest(peer.Bitfield{0x80}); !ok {
		t.Fatalf("expected block to be released immediately on send failure")
	}
}
