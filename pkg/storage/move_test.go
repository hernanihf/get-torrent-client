package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
)

func TestStorageMoveLocation(t *testing.T) {
	dir1 := t.TempDir()
	dir2 := t.TempDir()

	meta := &metainfo.TorrentMeta{
		Name:        "testfile.txt",
		PieceLength: 16,
		TotalLength: 32,
		Pieces:      make([][20]byte, 2),
		Files: []metainfo.FileInfo{
			{Length: 32, Path: []string{"testfile.txt"}},
		},
	}

	store, err := NewStorage(dir1, meta)
	if err != nil {
		t.Fatalf("NewStorage failed: %v", err)
	}

	piece0 := bytes.Repeat([]byte("A"), 16)
	if err := store.WritePiece(0, piece0); err != nil {
		t.Fatalf("WritePiece 0 failed: %v", err)
	}

	// Move to dir2 with moveFiles = true
	if err := store.MoveLocation(dir2, true); err != nil {
		t.Fatalf("MoveLocation failed: %v", err)
	}

	// Verify old file gone and new file exists with content
	oldPath := filepath.Join(dir1, "testfile.txt")
	newPath := filepath.Join(dir2, "testfile.txt")

	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Errorf("expected old file %s to be moved/deleted", oldPath)
	}
	if _, err := os.Stat(newPath); err != nil {
		t.Errorf("expected new file %s to exist: %v", newPath, err)
	}

	// Read piece from new location
	readBack, err := store.ReadPiece(0, 16)
	if err != nil {
		t.Fatalf("ReadPiece from new location failed: %v", err)
	}
	if !bytes.Equal(readBack, piece0) {
		t.Errorf("readBack = %q, want %q", string(readBack), string(piece0))
	}
	_ = store.Close()
}

func TestStorageRenamePath(t *testing.T) {
	dir := t.TempDir()

	meta := &metainfo.TorrentMeta{
		Name:        "my_folder",
		PieceLength: 16,
		TotalLength: 32,
		Pieces:      make([][20]byte, 2),
		Files: []metainfo.FileInfo{
			{Length: 16, Path: []string{"sub", "file1.txt"}},
			{Length: 16, Path: []string{"sub", "file2.txt"}},
		},
	}

	store, err := NewStorage(dir, meta)
	if err != nil {
		t.Fatalf("NewStorage failed: %v", err)
	}

	data := bytes.Repeat([]byte("X"), 16)
	if err := store.WritePiece(0, data); err != nil {
		t.Fatalf("WritePiece failed: %v", err)
	}

	// Rename directory sub -> nested
	targetPath := filepath.Join("my_folder", "sub")
	if err := store.RenamePath(targetPath, "nested"); err != nil {
		t.Fatalf("RenamePath failed: %v", err)
	}

	// Check files moved
	expectedNewPath := filepath.Join(dir, "my_folder", "nested", "file1.txt")
	if _, err := os.Stat(expectedNewPath); err != nil {
		t.Errorf("expected file at %s: %v", expectedNewPath, err)
	}

	// Read piece again through store
	readBack, err := store.ReadPiece(0, 16)
	if err != nil {
		t.Fatalf("ReadPiece failed after rename: %v", err)
	}
	if !bytes.Equal(readBack, data) {
		t.Errorf("readBack = %q, want %q", string(readBack), string(data))
	}

	// Rename single file
	fileTargetPath := filepath.Join("my_folder", "nested", "file1.txt")
	if err := store.RenamePath(fileTargetPath, "renamed.txt"); err != nil {
		t.Fatalf("RenamePath single file failed: %v", err)
	}

	expectedSingle := filepath.Join(dir, "my_folder", "nested", "renamed.txt")
	if _, err := os.Stat(expectedSingle); err != nil {
		t.Errorf("expected file at %s: %v", expectedSingle, err)
	}
	_ = store.Close()
}
