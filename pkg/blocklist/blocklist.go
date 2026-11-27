package blocklist

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

// IPRange represents an inclusive range of IPv4 addresses.
type IPRange struct {
	Start uint32
	End   uint32
}

// Blocklist holds an in-memory list of blocked IPv4 and IPv6 ranges.
type Blocklist struct {
	mu     sync.RWMutex
	v4     []IPRange
	v6     []*net.IPNet
	count  int
	loaded bool
}

// New creates an empty Blocklist.
func New() *Blocklist {
	return &Blocklist{}
}

// Count returns the number of blocked ranges.
func (b *Blocklist) Count() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.count
}

// IsBlocked reports whether the given IP is blocked.
func (b *Blocklist) IsBlocked(ip net.IP) bool {
	if ip == nil {
		return false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if !b.loaded || b.count == 0 {
		return false
	}

	if ip4 := ip.To4(); ip4 != nil {
		val := binary.BigEndian.Uint32(ip4)
		// Binary search in sorted v4 ranges
		i := sort.Search(len(b.v4), func(i int) bool {
			return b.v4[i].End >= val
		})
		if i < len(b.v4) && b.v4[i].Start <= val && val <= b.v4[i].End {
			return true
		}
		return false
	}

	// Check IPv6
	for _, n := range b.v6 {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// LoadFile reads and parses a blocklist file (plain text or gzip-compressed).
func (b *Blocklist) LoadFile(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	return b.LoadReader(f)
}

// LoadReader parses blocklist data from an io.Reader. Supports gzip automatically.
func (b *Blocklist) LoadReader(r io.Reader) (int, error) {
	// Read a small header to detect gzip (magic bytes 0x1f, 0x8b)
	br := bufio.NewReader(r)
	head, err := br.Peek(2)
	var reader io.Reader = br
	if err == nil && len(head) >= 2 && head[0] == 0x1f && head[1] == 0x8b {
		gz, err := gzip.NewReader(br)
		if err != nil {
			return 0, fmt.Errorf("gzip decompression error: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	var v4Ranges []IPRange
	var v6Nets []*net.IPNet
	scanner := bufio.NewScanner(reader)
	// Support larger line buffers if needed
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
			continue
		}

		// Try parsing CIDR notation e.g. "1.2.3.0/24"
		if strings.Contains(line, "/") {
			token := line
			if idx := strings.Index(line, " "); idx != -1 {
				token = line[:idx]
			}
			if _, ipNet, err := net.ParseCIDR(token); err == nil {
				if ip4 := ipNet.IP.To4(); ip4 != nil {
					mask := binary.BigEndian.Uint32(ipNet.Mask)
					start := binary.BigEndian.Uint32(ip4) & mask
					end := start | ^mask
					v4Ranges = append(v4Ranges, IPRange{Start: start, End: end})
				} else {
					v6Nets = append(v6Nets, ipNet)
				}
				continue
			}
		}

		// Try P2P format: "Description:StartIP-EndIP" or "StartIP-EndIP"
		target := line
		if idx := strings.LastIndex(line, ":"); idx != -1 {
			target = strings.TrimSpace(line[idx+1:])
		}

		if parts := strings.Split(target, "-"); len(parts) == 2 {
			startIP := net.ParseIP(strings.TrimSpace(parts[0]))
			endIP := net.ParseIP(strings.TrimSpace(parts[1]))
			if startIP != nil && endIP != nil {
				s4, e4 := startIP.To4(), endIP.To4()
				if s4 != nil && e4 != nil {
					sVal := binary.BigEndian.Uint32(s4)
					eVal := binary.BigEndian.Uint32(e4)
					if sVal > eVal {
						sVal, eVal = eVal, sVal
					}
					v4Ranges = append(v4Ranges, IPRange{Start: sVal, End: eVal})
					continue
				}
			}
		}

		// Single IP
		if ip := net.ParseIP(target); ip != nil {
			if ip4 := ip.To4(); ip4 != nil {
				val := binary.BigEndian.Uint32(ip4)
				v4Ranges = append(v4Ranges, IPRange{Start: val, End: val})
			} else {
				v6Nets = append(v6Nets, &net.IPNet{IP: ip, Mask: net.CIDRMask(128, 128)})
			}
		}
	}

	if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
		return 0, fmt.Errorf("scanning blocklist: %w", err)
	}

	merged := mergeRanges(v4Ranges)
	total := len(merged) + len(v6Nets)

	b.mu.Lock()
	b.v4 = merged
	b.v6 = v6Nets
	b.count = total
	b.loaded = true
	b.mu.Unlock()

	return total, nil
}

// Download downloads blocklist from a URL, saves to dstPath, and loads it into memory.
func (b *Blocklist) Download(ctx context.Context, rawURL string, dstPath string) (int, error) {
	if rawURL == "" {
		return 0, errors.New("empty blocklist url")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return 0, fmt.Errorf("creating http request: %w", err)
	}
	req.Header.Set("User-Agent", "get-torrent/1.0")

	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("downloading blocklist: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("unexpected status %s downloading blocklist", resp.Status)
	}

	// Read body into memory or temp buffer
	var buf bytes.Buffer
	tr := io.TeeReader(resp.Body, &buf)

	count, err := b.LoadReader(tr)
	if err != nil {
		return 0, fmt.Errorf("parsing downloaded blocklist: %w", err)
	}

	// Persist to dstPath if requested
	if dstPath != "" {
		tmpPath := dstPath + ".tmp"
		if err := os.WriteFile(tmpPath, buf.Bytes(), 0644); err != nil {
			return count, fmt.Errorf("writing blocklist file: %w", err)
		}
		if err := os.Rename(tmpPath, dstPath); err != nil {
			return count, fmt.Errorf("renaming blocklist file: %w", err)
		}
	}

	return count, nil
}

// mergeRanges sorts and merges overlapping/contiguous IPv4 ranges.
func mergeRanges(ranges []IPRange) []IPRange {
	if len(ranges) == 0 {
		return nil
	}

	sort.Slice(ranges, func(i, j int) bool {
		if ranges[i].Start == ranges[j].Start {
			return ranges[i].End < ranges[j].End
		}
		return ranges[i].Start < ranges[j].Start
	})

	merged := make([]IPRange, 0, len(ranges))
	curr := ranges[0]

	for i := 1; i < len(ranges); i++ {
		next := ranges[i]
		if next.Start <= curr.End+1 && (curr.End != ^uint32(0)) {
			if next.End > curr.End {
				curr.End = next.End
			}
		} else {
			merged = append(merged, curr)
			curr = next
		}
	}
	merged = append(merged, curr)
	return merged
}
