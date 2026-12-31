package engine

import (
	"sort"

	"github.com/hernanihf/get-torrent-client/pkg/bandwidth"
)

// BandwidthGroup defines shared bandwidth limits for torrents assigned to the group
// (Transmission's group-get / group-set).
type BandwidthGroup struct {
	Name                  string `json:"name"`
	HonorsSessionLimits   bool   `json:"honorsSessionLimits"`
	SpeedLimitDownEnabled bool   `json:"speed-limit-down-enabled"`
	SpeedLimitDown        int64  `json:"speed-limit-down"` // KB/s (1000 bytes/s)
	SpeedLimitUpEnabled   bool   `json:"speed-limit-up-enabled"`
	SpeedLimitUp          int64  `json:"speed-limit-up"` // KB/s (1000 bytes/s)
}

type groupState struct {
	cfg  BandwidthGroup
	down *bandwidth.Limiter
	up   *bandwidth.Limiter
}

func (g *groupState) applyLimits() {
	g.down.SetLimit(g.cfg.SpeedLimitDown*SpeedUnit, g.cfg.SpeedLimitDownEnabled)
	g.up.SetLimit(g.cfg.SpeedLimitUp*SpeedUnit, g.cfg.SpeedLimitUpEnabled)
}

// GetGroups returns the named bandwidth groups, or all groups sorted by name if names is empty.
func (e *Engine) GetGroups(names []string) []BandwidthGroup {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if len(names) == 0 {
		out := make([]BandwidthGroup, 0, len(e.groups))
		for _, g := range e.groups {
			out = append(out, g.cfg)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		return out
	}

	out := make([]BandwidthGroup, 0, len(names))
	for _, name := range names {
		if g, ok := e.groups[name]; ok {
			out = append(out, g.cfg)
		}
	}
	return out
}

// SetGroup creates or updates a bandwidth group and applies its speed limits immediately.
func (e *Engine) SetGroup(name string, fn func(*BandwidthGroup)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.setGroupLocked(name, fn)
}

func (e *Engine) setGroupLocked(name string, fn func(*BandwidthGroup)) {
	if e.groups == nil {
		e.groups = make(map[string]*groupState)
	}
	g, ok := e.groups[name]
	if !ok {
		g = &groupState{
			cfg: BandwidthGroup{
				Name:                name,
				HonorsSessionLimits: true,
			},
			down: bandwidth.NewLimiter(),
			up:   bandwidth.NewLimiter(),
		}
		e.groups[name] = g
	}
	fn(&g.cfg)
	g.cfg.Name = name
	g.applyLimits()
}

// SetTorrentLabels replaces the labels assigned to a torrent.
func (e *Engine) SetTorrentLabels(id int, labels []string) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return errTorrentNotFound(id)
	}
	cleaned := make([]string, 0, len(labels))
	seen := make(map[string]bool, len(labels))
	for _, l := range labels {
		if l != "" && !seen[l] {
			seen[l] = true
			cleaned = append(cleaned, l)
		}
	}
	t.mu.Lock()
	t.Labels = cleaned
	t.mu.Unlock()
	return nil
}

// SetTorrentGroup assigns a torrent to a bandwidth group (or "" to clear it).
func (e *Engine) SetTorrentGroup(id int, group string) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return errTorrentNotFound(id)
	}
	t.mu.Lock()
	t.Group = group
	t.mu.Unlock()
	return nil
}
