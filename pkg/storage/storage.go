package storage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
)

var (
	ErrPieceOutOfBounds = errors.New("piece index exceeds total pieces")
)

// FileEntry represents an individual target file within the torrent's global byte stream.
type FileEntry struct {
	RelPath      string
	FullPath     string
	Length       int64
	GlobalOffset int64
	Handle       *os.File
}

// Storage manages disk allocation, writing, and reading across single or multi-file torrents.
type Storage struct {
	DownloadDir string
	PieceLength int64
	TotalLength int64
	NumPieces   int
	Files       []FileEntry
	mu          sync.RWMutex
}

// NewStorage initializes files and directories on disk based on torrent metainfo.
func NewStorage(downloadDir string, meta *metainfo.TorrentMeta) (*Storage, error) {
	return NewStorageWithPaths(downloadDir, meta, nil)
}

// NewStorageWithPaths initializes files on disk, overriding relative paths when customRelPaths are provided.
func NewStorageWithPaths(downloadDir string, meta *metainfo.TorrentMeta, customRelPaths []string) (*Storage, error) {
	if err := os.MkdirAll(downloadDir, 0755); err != nil {
		return nil, fmt.Errorf("creating download directory %s: %w", downloadDir, err)
	}

	files := make([]FileEntry, 0, len(meta.Files))
	var currentOffset int64

	isMultiFile := len(meta.Files) > 1 || (len(meta.Files) == 1 && len(meta.Files[0].Path) > 1)

	for i, f := range meta.Files {
		var relPath string
		if i < len(customRelPaths) && customRelPaths[i] != "" {
			clean := filepath.Clean(filepath.FromSlash(customRelPaths[i]))
			if !filepath.IsAbs(clean) && clean != "." && !strings.HasPrefix(clean, "..") {
				relPath = clean
			}
		}
		if relPath == "" {
			if isMultiFile {
				pathSegments := append([]string{meta.Name}, f.Path...)
				relPath = filepath.Join(pathSegments...)
			} else {
				relPath = meta.Name
			}
		}

		fullPath := filepath.Join(downloadDir, relPath)

		// Ensure parent directories exist
		if err := os.MkdirAll(filepath.Dir(fullPath), 0755); err != nil {
			return nil, fmt.Errorf("creating parent directory for %s: %w", fullPath, err)
		}

		// Open or create file with read/write permissions
		handle, err := os.OpenFile(fullPath, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			return nil, fmt.Errorf("opening file %s: %w", fullPath, err)
		}

		// Pre-truncate file to required length. Files already the right size are left alone:
		// truncating bumps the modification time, which resume data uses to detect changes.
		info, err := handle.Stat()
		if err != nil {
			_ = handle.Close()
			return nil, fmt.Errorf("stat %s: %w", fullPath, err)
		}
		if info.Size() != f.Length {
			if err := handle.Truncate(f.Length); err != nil {
				_ = handle.Close()
				return nil, fmt.Errorf("pre-allocating file %s to %d bytes: %w", fullPath, f.Length, err)
			}
		}

		files = append(files, FileEntry{
			RelPath:      relPath,
			FullPath:     fullPath,
			Length:       f.Length,
			GlobalOffset: currentOffset,
			Handle:       handle,
		})

		currentOffset += f.Length
	}

	return &Storage{
		DownloadDir: downloadDir,
		PieceLength: meta.PieceLength,
		TotalLength: meta.TotalLength,
		NumPieces:   len(meta.Pieces),
		Files:       files,
	}, nil
}

// WritePiece writes the full piece byte buffer across file boundaries at the appropriate offsets.
func (s *Storage) WritePiece(index int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if index < 0 || index >= s.NumPieces {
		return ErrPieceOutOfBounds
	}

	pieceStart := int64(index) * s.PieceLength
	pieceEnd := pieceStart + int64(len(data))

	var bytesWritten int
	for _, f := range s.Files {
		fileStart := f.GlobalOffset
		fileEnd := f.GlobalOffset + f.Length

		// Check if this file overlaps with the piece byte range
		if pieceEnd <= fileStart || pieceStart >= fileEnd {
			continue
		}

		// Calculate overlap range
		overlapStart := max(pieceStart, fileStart)
		overlapEnd := min(pieceEnd, fileEnd)
		overlapLen := overlapEnd - overlapStart

		// Offset inside the piece data buffer
		pieceBufferOffset := overlapStart - pieceStart
		// Offset inside the specific file
		fileWriteOffset := overlapStart - fileStart

		chunk := data[pieceBufferOffset : pieceBufferOffset+overlapLen]
		n, err := f.Handle.WriteAt(chunk, fileWriteOffset)
		if err != nil {
			return fmt.Errorf("writing to file %s at offset %d: %w", f.FullPath, fileWriteOffset, err)
		}
		bytesWritten += n
	}

	if bytesWritten != len(data) {
		return fmt.Errorf("partial piece write: expected %d bytes, wrote %d", len(data), bytesWritten)
	}

	return nil
}

// ReadPiece reads a complete piece from disk across file boundaries.
func (s *Storage) ReadPiece(index int, length int) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if index < 0 || index >= s.NumPieces {
		return nil, ErrPieceOutOfBounds
	}

	pieceStart := int64(index) * s.PieceLength
	pieceEnd := pieceStart + int64(length)
	buf := make([]byte, length)

	var bytesRead int
	for _, f := range s.Files {
		fileStart := f.GlobalOffset
		fileEnd := f.GlobalOffset + f.Length

		if pieceEnd <= fileStart || pieceStart >= fileEnd {
			continue
		}

		overlapStart := max(pieceStart, fileStart)
		overlapEnd := min(pieceEnd, fileEnd)
		overlapLen := overlapEnd - overlapStart

		pieceBufferOffset := overlapStart - pieceStart
		fileReadOffset := overlapStart - fileStart

		chunk := buf[pieceBufferOffset : pieceBufferOffset+overlapLen]
		n, err := f.Handle.ReadAt(chunk, fileReadOffset)
		if err != nil {
			return nil, fmt.Errorf("reading from file %s at offset %d: %w", f.FullPath, fileReadOffset, err)
		}
		bytesRead += n
	}

	if bytesRead != length {
		return nil, fmt.Errorf("partial piece read: expected %d bytes, read %d", length, bytesRead)
	}

	return buf, nil
}

// FileStamp identifies the on-disk version of a file for resume data: if size or modification
// time differ from the saved stamp, the file may have changed and must be rechecked.
type FileStamp struct {
	Size    int64 `json:"size"`
	ModTime int64 `json:"mtime"` // Unix nanoseconds
}

// FileStamps returns the current stamp of every file, in torrent order.
func (s *Storage) FileStamps() ([]FileStamp, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	stamps := make([]FileStamp, len(s.Files))
	for i, f := range s.Files {
		info, err := os.Stat(f.FullPath)
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", f.FullPath, err)
		}
		stamps[i] = FileStamp{Size: info.Size(), ModTime: info.ModTime().UnixNano()}
	}
	return stamps, nil
}

// RelPaths returns a snapshot of all file relative paths using forward slashes.
func (s *Storage) RelPaths() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]string, len(s.Files))
	for i, f := range s.Files {
		out[i] = filepath.ToSlash(f.RelPath)
	}
	return out
}

// Close closes all open file handles.
func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var firstErr error
	for i := range s.Files {
		if s.Files[i].Handle != nil {
			if err := s.Files[i].Handle.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			s.Files[i].Handle = nil
		}
	}
	return firstErr
}

// MoveLocation moves or points the storage to a new base directory.
// If moveFiles is true, files are moved from the old location to newDir.
func (s *Storage) MoveLocation(newDir string, moveFiles bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	newDir, err := filepath.Abs(newDir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(newDir, 0755); err != nil {
		return fmt.Errorf("creating target directory %s: %w", newDir, err)
	}

	// Close open handles first
	for i := range s.Files {
		if s.Files[i].Handle != nil {
			_ = s.Files[i].Handle.Close()
			s.Files[i].Handle = nil
		}
	}

	for i := range s.Files {
		oldFull := s.Files[i].FullPath
		newFull := filepath.Join(newDir, s.Files[i].RelPath)

		if moveFiles && oldFull != newFull {
			if _, err := os.Stat(oldFull); err == nil {
				if err := os.MkdirAll(filepath.Dir(newFull), 0755); err != nil {
					return fmt.Errorf("creating directory for %s: %w", newFull, err)
				}
				// Try rename first
				if err := os.Rename(oldFull, newFull); err != nil {
					// Fallback to copy + remove for cross-device moves
					if err := copyFile(oldFull, newFull); err != nil {
						return fmt.Errorf("moving file %s to %s: %w", oldFull, newFull, err)
					}
					_ = os.Remove(oldFull)
				}
			}
		}

		// Reopen handle in new location
		if err := os.MkdirAll(filepath.Dir(newFull), 0755); err != nil {
			return fmt.Errorf("creating parent directory %s: %w", newFull, err)
		}
		handle, err := os.OpenFile(newFull, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			return fmt.Errorf("reopening %s: %w", newFull, err)
		}

		s.Files[i].FullPath = newFull
		s.Files[i].Handle = handle
	}

	s.DownloadDir = newDir
	return nil
}

// RenamePath renames a file or directory path within the torrent.
// targetPath matches RelPath or a directory prefix of RelPath.
func (s *Storage) RenamePath(targetPath, newName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	targetPath = filepath.Clean(targetPath)
	newName = filepath.Clean(newName)
	if targetPath == "." || newName == "." || newName == "" {
		return errors.New("invalid path or new name")
	}

	// Find matching files
	var matchedIndices []int
	for i, f := range s.Files {
		rel := filepath.Clean(f.RelPath)
		if rel == targetPath || strings.HasPrefix(rel, targetPath+string(filepath.Separator)) {
			matchedIndices = append(matchedIndices, i)
		}
	}

	if len(matchedIndices) == 0 {
		return fmt.Errorf("path %q not found in torrent files", targetPath)
	}

	// Close open handles for affected files
	for _, idx := range matchedIndices {
		if s.Files[idx].Handle != nil {
			_ = s.Files[idx].Handle.Close()
			s.Files[idx].Handle = nil
		}
	}

	// Calculate new relative paths
	targetBase := filepath.Dir(targetPath)
	newTargetPath := filepath.Join(targetBase, newName)
	if targetBase == "." {
		newTargetPath = newName
	}

	oldFullTarget := filepath.Join(s.DownloadDir, targetPath)
	newFullTarget := filepath.Join(s.DownloadDir, newTargetPath)

	// If disk path exists, rename on disk
	if _, err := os.Stat(oldFullTarget); err == nil {
		_ = os.MkdirAll(filepath.Dir(newFullTarget), 0755)
		if err := os.Rename(oldFullTarget, newFullTarget); err != nil {
			if err := copyPath(oldFullTarget, newFullTarget); err != nil {
				return fmt.Errorf("renaming disk path %s to %s: %w", oldFullTarget, newFullTarget, err)
			}
			_ = os.RemoveAll(oldFullTarget)
		}
	}

	// Update FileEntries and reopen handles
	for _, idx := range matchedIndices {
		rel := filepath.Clean(s.Files[idx].RelPath)
		var newRel string
		if rel == targetPath {
			newRel = newTargetPath
		} else {
			sub := strings.TrimPrefix(rel, targetPath+string(filepath.Separator))
			newRel = filepath.Join(newTargetPath, sub)
		}

		newFull := filepath.Join(s.DownloadDir, newRel)
		_ = os.MkdirAll(filepath.Dir(newFull), 0755)
		handle, err := os.OpenFile(newFull, os.O_RDWR|os.O_CREATE, 0644)
		if err != nil {
			return fmt.Errorf("opening renamed file %s: %w", newFull, err)
		}

		s.Files[idx].RelPath = newRel
		s.Files[idx].FullPath = newFull
		s.Files[idx].Handle = handle
	}

	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}

func copyPath(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return copyFile(src, dst)
	}

	if err := os.MkdirAll(dst, 0755); err != nil {
		return err
	}

	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		s := filepath.Join(src, entry.Name())
		d := filepath.Join(dst, entry.Name())
		if err := copyPath(s, d); err != nil {
			return err
		}
	}
	return nil
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
