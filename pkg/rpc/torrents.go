package rpc

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"mime"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/engine"
	"github.com/hernanihf/get-torrent-client/pkg/search"
	"github.com/hernanihf/get-torrent-client/pkg/storage"
)

// Transmission torrent status codes (tr_torrent_activity).
const (
	statusStopped      = 0
	statusCheckWait    = 1
	statusCheck        = 2
	statusDownloadWait = 3
	statusDownload     = 4
	statusSeedWait     = 5
	statusSeed         = 6
)

// Sentinel values used by Transmission for eta and uploadRatio.
const (
	etaNotAvailable = -1
	etaUnknown      = -2
	ratioNA         = -1.0
	ratioInf        = -2.0
)

func statusCode(s engine.TorrentState) int {
	switch s {
	case engine.StateDownloading:
		return statusDownload
	case engine.StateSeeding:
		return statusSeed
	case engine.StateChecking:
		return statusCheck
	default:
		return statusStopped
	}
}

func statusForTorrent(st engine.TorrentStatus) int {
	switch st.State {
	case engine.StateDownloading:
		return statusDownload
	case engine.StateSeeding:
		return statusSeed
	case engine.StateChecking:
		return statusCheck
	case engine.StateQueued:
		if st.QueuedSeed {
			return statusSeedWait
		}
		return statusDownloadWait
	default:
		return statusStopped
	}
}

// fieldCtx carries one torrent's snapshot while fields are rendered; expensive parts are
// computed at most once, and only if a requested field needs them.
type fieldCtx struct {
	e        *engine.Engine
	t        *engine.ManagedTorrent
	st       engine.TorrentStatus
	queuePos int

	files    []engine.FileStatus
	snap     *storage.Snapshot
	trackers []engine.TrackerStatus
}

func (c *fieldCtx) fileList() []engine.FileStatus {
	if c.files == nil {
		c.files = c.t.Files()
	}
	return c.files
}

func (c *fieldCtx) snapshot() *storage.Snapshot {
	if c.snap == nil {
		snap := c.t.PieceSnapshot()
		c.snap = &snap
	}
	return c.snap
}

func (c *fieldCtx) trackerList() []engine.TrackerStatus {
	if c.trackers == nil {
		c.trackers = c.t.TrackerList()
	}
	return c.trackers
}

func (c *fieldCtx) pieceLength(i int) int64 {
	if i == c.st.PieceCount-1 {
		return c.st.TotalSize - int64(i)*c.st.PieceSize
	}
	return c.st.PieceSize
}

// torrentFields renders every supported legacy torrent-get field (Transmission 4.0.x names).
var torrentFields = map[string]func(c *fieldCtx) any{
	"activityDate": func(c *fieldCtx) any { return c.st.ActivityDate },
	"addedDate":    func(c *fieldCtx) any { return c.st.AddedDate },
	"availability": func(c *fieldCtx) any {
		snap := c.snapshot()
		out := make([]int, len(snap.Availability))
		for i, n := range snap.Availability {
			out[i] = n
			if snap.Have.HasPiece(i) {
				out[i] = -1
			}
		}
		return out
	},
	"bandwidthPriority": func(c *fieldCtx) any { return 0 },
	"comment":           func(c *fieldCtx) any { return c.st.Comment },
	"corruptEver":       func(c *fieldCtx) any { return c.st.CorruptEver },
	"creator":           func(c *fieldCtx) any { return c.st.Creator },
	"dateCreated":       func(c *fieldCtx) any { return c.st.DateCreated },
	"desiredAvailable": func(c *fieldCtx) any {
		snap := c.snapshot()
		var n int64
		for i, avail := range snap.Availability {
			if avail > 0 && !snap.Have.HasPiece(i) && (snap.Wanted == nil || snap.Wanted[i]) {
				n += c.pieceLength(i)
			}
		}
		return n
	},
	"doneDate":        func(c *fieldCtx) any { return c.st.DoneDate },
	"downloadDir":     func(c *fieldCtx) any { return c.st.DownloadDir },
	"downloadedEver":  func(c *fieldCtx) any { return c.st.Downloaded },
	"downloadLimit":   func(c *fieldCtx) any { return c.t.Limits().DownloadLimit },
	"downloadLimited": func(c *fieldCtx) any { return c.t.Limits().DownloadLimited },
	"editDate":        func(c *fieldCtx) any { return 0 },
	"error":           func(c *fieldCtx) any { return c.st.ErrorKind },
	"errorString":     func(c *fieldCtx) any { return c.st.Error },
	"eta": func(c *fieldCtx) any {
		if c.st.MetadataPercentComplete < 1 {
			return etaUnknown // size unknown until the magnet's metadata arrives
		}
		switch c.st.State {
		case engine.StateDownloading:
			if c.st.RateDownload <= 0 {
				return etaUnknown
			}
			return c.st.Left / c.st.RateDownload
		case engine.StateSeeding:
			// Time until the seed ratio is reached, as in Transmission.
			goal, ok := c.e.SeedRatioGoal(c.t)
			if !ok {
				return etaNotAvailable
			}
			if c.st.RateUpload <= 0 {
				return etaUnknown
			}
			return max(goal-c.st.Uploaded, 0) / c.st.RateUpload
		}
		return etaNotAvailable
	},
	"etaIdle": func(c *fieldCtx) any {
		if c.st.State != engine.StateSeeding {
			return etaNotAvailable
		}
		left, ok := c.e.SeedIdleRemaining(c.t, time.Now())
		if !ok {
			return etaNotAvailable
		}
		return int64(left / time.Second)
	},
	"file-count": func(c *fieldCtx) any { return len(c.fileList()) },
	"files": func(c *fieldCtx) any {
		out := make([]map[string]any, 0, len(c.fileList()))
		for _, f := range c.fileList() {
			out = append(out, map[string]any{"bytesCompleted": f.BytesCompleted, "length": f.Length, "name": f.Name})
		}
		return out
	},
	"fileStats": func(c *fieldCtx) any {
		out := make([]map[string]any, 0, len(c.fileList()))
		for _, f := range c.fileList() {
			out = append(out, map[string]any{"bytesCompleted": f.BytesCompleted, "wanted": f.Wanted, "priority": f.Priority})
		}
		return out
	},
	"group":               func(c *fieldCtx) any { return c.st.Group },
	"hashString":          func(c *fieldCtx) any { return hex.EncodeToString(c.st.InfoHash[:]) },
	"haveUnchecked":       func(c *fieldCtx) any { return 0 },
	"haveValid":           func(c *fieldCtx) any { return c.st.HaveValid },
	"honorsSessionLimits": func(c *fieldCtx) any { return c.t.Limits().HonorsSessionLimits },
	"id":                  func(c *fieldCtx) any { return c.st.ID },
	"isFinished":          func(c *fieldCtx) any { return c.t.Finished() },
	"isPrivate":           func(c *fieldCtx) any { return c.st.Private },
	"isStalled":           func(c *fieldCtx) any { return false },
	"labels": func(c *fieldCtx) any {
		if c.st.Labels == nil {
			return []string{}
		}
		return c.st.Labels
	},
	"leftUntilDone": func(c *fieldCtx) any { return c.st.Left },
	"magnetLink": func(c *fieldCtx) any {
		if c.st.MagnetURI != "" {
			return c.st.MagnetURI
		}
		link := "magnet:?xt=urn:btih:" + hex.EncodeToString(c.st.InfoHash[:]) + "&dn=" + url.QueryEscape(c.st.Name)
		for _, tr := range c.trackerList() {
			link += "&tr=" + url.QueryEscape(tr.Announce)
		}
		return link
	},
	"manualAnnounceTime":      func(c *fieldCtx) any { return -1 },
	"maxConnectedPeers":       func(c *fieldCtx) any { return engine.MaxPeersPerTorrent },
	"metadataPercentComplete": func(c *fieldCtx) any { return c.st.MetadataPercentComplete },
	"name":                    func(c *fieldCtx) any { return c.st.Name },
	"peer-limit":              func(c *fieldCtx) any { return engine.MaxPeersPerTorrent },
	"peers": func(c *fieldCtx) any {
		peers := c.t.PeerList()
		out := make([]map[string]any, 0, len(peers))
		for _, p := range peers {
			out = append(out, map[string]any{
				"address":            p.Address,
				"clientName":         p.ClientName,
				"clientIsChoked":     p.ClientIsChoked,
				"clientIsInterested": p.ClientIsInterested,
				"flagStr":            flagStr(p),
				"isDownloadingFrom":  p.RateToClient > 0,
				"isEncrypted":        p.IsEncrypted,
				"isIncoming":         p.IsIncoming,
				"isUploadingTo":      p.RateToPeer > 0,
				"isUTP":              false,
				"peerIsChoked":       p.PeerIsChoked,
				"peerIsInterested":   p.PeerIsInterested,
				"port":               p.Port,
				"progress":           p.Progress,
				"rateToClient":       p.RateToClient,
				"rateToPeer":         p.RateToPeer,
			})
		}
		return out
	},
	"peersConnected": func(c *fieldCtx) any { return c.st.ActivePeers },
	"peersFrom": func(c *fieldCtx) any {
		return map[string]any{
			"fromCache":    0,
			"fromDht":      c.st.PeersFrom[engine.SourceDHT],
			"fromIncoming": c.st.PeersFrom[engine.SourceIncoming],
			"fromLpd":      0,
			"fromLtep":     0,
			"fromPex":      c.st.PeersFrom[engine.SourcePEX],
			"fromTracker":  c.st.PeersFrom[engine.SourceTracker],
		}
	},
	"peersGettingFromUs": func(c *fieldCtx) any { return c.st.PeersGettingFromUs },
	"peersSendingToUs":   func(c *fieldCtx) any { return c.st.PeersSendingToUs },
	"percentComplete":    func(c *fieldCtx) any { return c.st.PercentComplete },
	"percentDone":        func(c *fieldCtx) any { return c.st.PercentDone }, // of the wanted files
	"pieces": func(c *fieldCtx) any {
		return base64.StdEncoding.EncodeToString(c.snapshot().Have)
	},
	"pieceCount": func(c *fieldCtx) any { return c.st.PieceCount },
	"pieceSize":  func(c *fieldCtx) any { return c.st.PieceSize },
	"priorities": func(c *fieldCtx) any {
		out := make([]int, 0, len(c.fileList()))
		for _, f := range c.fileList() {
			out = append(out, int(f.Priority))
		}
		return out
	},
	"primary-mime-type": func(c *fieldCtx) any {
		var largest engine.FileStatus
		for _, f := range c.fileList() {
			if f.Length > largest.Length {
				largest = f
			}
		}
		if t := mime.TypeByExtension(path.Ext(largest.Name)); t != "" {
			return strings.SplitN(t, ";", 2)[0]
		}
		return "application/octet-stream"
	},
	"queuePosition":      func(c *fieldCtx) any { return c.st.QueuePosition },
	"rateDownload":       func(c *fieldCtx) any { return c.st.RateDownload },
	"rateUpload":         func(c *fieldCtx) any { return c.st.RateUpload },
	"recheckProgress":    func(c *fieldCtx) any { return c.st.RecheckProgress },
	"secondsDownloading": func(c *fieldCtx) any { return c.st.SecondsDownloading },
	"secondsSeeding":     func(c *fieldCtx) any { return c.st.SecondsSeeding },
	"securityStatus":     func(c *fieldCtx) any { return c.st.SecurityStatus },
	"securityThreat":     func(c *fieldCtx) any { return c.st.SecurityThreat },
	"seedIdleLimit":      func(c *fieldCtx) any { return c.t.Limits().SeedIdleLimit },
	"seedIdleMode":       func(c *fieldCtx) any { return c.t.Limits().SeedIdleMode },
	"seedRatioLimit":     func(c *fieldCtx) any { return c.t.Limits().SeedRatioLimit },
	"seedRatioMode":      func(c *fieldCtx) any { return c.t.Limits().SeedRatioMode },
	"sizeWhenDone":       func(c *fieldCtx) any { return c.st.SizeWhenDone },
	"startDate":          func(c *fieldCtx) any { return c.st.StartDate },
	"status":             func(c *fieldCtx) any { return statusForTorrent(c.st) },
	"trackers": func(c *fieldCtx) any {
		out := make([]map[string]any, 0, len(c.trackerList()))
		for _, tr := range c.trackerList() {
			out = append(out, map[string]any{
				"announce": tr.Announce, "id": tr.ID, "scrape": "", "sitename": sitename(tr.Announce), "tier": tr.Tier,
			})
		}
		return out
	},
	"trackerList": func(c *fieldCtx) any {
		// One URL per line; tiers separated by a blank line.
		var b strings.Builder
		for i, tr := range c.trackerList() {
			if i > 0 {
				b.WriteString("\n")
				if tr.Tier != c.trackerList()[i-1].Tier {
					b.WriteString("\n")
				}
			}
			b.WriteString(tr.Announce)
		}
		return b.String()
	},
	"trackerStats": func(c *fieldCtx) any {
		out := make([]map[string]any, 0, len(c.trackerList()))
		for _, tr := range c.trackerList() {
			host := tr.Announce
			if u, err := url.Parse(tr.Announce); err == nil && u.Host != "" {
				host = u.Scheme + "://" + u.Host
			}
			announceState := 0 // inactive
			if c.st.State == engine.StateDownloading || c.st.State == engine.StateSeeding {
				announceState = 1 // waiting
			}
			out = append(out, map[string]any{
				"announce": tr.Announce, "announceState": announceState, "downloadCount": -1,
				"hasAnnounced": tr.HasAnnounced, "hasScraped": false, "host": host, "id": tr.ID,
				"isBackup": false, "lastAnnouncePeerCount": tr.LastAnnouncePeerCount,
				"lastAnnounceResult": tr.LastAnnounceResult, "lastAnnounceStartTime": tr.LastAnnounceTime,
				"lastAnnounceSucceeded": tr.LastAnnounceSucceeded, "lastAnnounceTime": tr.LastAnnounceTime,
				"lastAnnounceTimedOut": strings.Contains(tr.LastAnnounceResult, "timeout"),
				"lastScrapeResult":     "", "lastScrapeStartTime": 0, "lastScrapeSucceeded": false,
				"lastScrapeTime": 0, "lastScrapeTimedOut": false, "leecherCount": tr.LeecherCount,
				"nextAnnounceTime": tr.NextAnnounceTime, "nextScrapeTime": 0, "scrape": "",
				"scrapeState": 0, "seederCount": tr.SeederCount, "sitename": sitename(tr.Announce), "tier": tr.Tier,
			})
		}
		return out
	},
	"totalSize":     func(c *fieldCtx) any { return c.st.TotalSize },
	"torrentFile":   func(c *fieldCtx) any { return c.st.TorrentFile },
	"uploadedEver":  func(c *fieldCtx) any { return c.st.Uploaded },
	"uploadLimit":   func(c *fieldCtx) any { return c.t.Limits().UploadLimit },
	"uploadLimited": func(c *fieldCtx) any { return c.t.Limits().UploadLimited },
	"uploadRatio": func(c *fieldCtx) any {
		// Transmission divides by downloadedEver, falling back to verified data (e.g. seeding
		// a torrent whose data was already present).
		down := c.st.Downloaded
		if down == 0 {
			down = c.st.HaveValid
		}
		switch {
		case down > 0:
			return float64(c.st.Uploaded) / float64(down)
		case c.st.Uploaded > 0:
			return ratioInf
		default:
			return ratioNA
		}
	},
	"wanted": func(c *fieldCtx) any {
		// 0/1 integers rather than booleans: Transmission 4.0.2 restored this for compatibility.
		out := make([]int, 0, len(c.fileList()))
		for _, f := range c.fileList() {
			if f.Wanted {
				out = append(out, 1)
			} else {
				out = append(out, 0)
			}
		}
		return out
	},
	"webseeds":            func(c *fieldCtx) any { return []string{} },
	"webseedsSendingToUs": func(c *fieldCtx) any { return 0 },
}

// allTorrentFields lists every supported field, sorted, for requests without "fields".
var allTorrentFields = func() []string {
	names := make([]string, 0, len(torrentFields))
	for name := range torrentFields {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}()

// flagStr renders Transmission's per-peer status letters.
func flagStr(p engine.PeerStatus) string {
	var b strings.Builder
	switch {
	case p.RateToClient > 0:
		b.WriteByte('D') // downloading from this peer
	case p.ClientIsInterested && !p.ClientIsChoked:
		b.WriteByte('d') // we would download, but nothing is flowing
	}
	switch {
	case p.RateToPeer > 0:
		b.WriteByte('U')
	case p.PeerIsInterested && !p.PeerIsChoked:
		b.WriteByte('u')
	}
	if !p.ClientIsChoked && !p.ClientIsInterested {
		b.WriteByte('K') // peer unchoked us, but we are not interested
	}
	if !p.PeerIsChoked && !p.PeerIsInterested {
		b.WriteByte('?') // we unchoked the peer, but it is not interested
	}
	if p.IsIncoming {
		b.WriteByte('I')
	}
	if p.Source == engine.SourceDHT {
		b.WriteByte('H')
	}
	return b.String()
}

// sitename derives Transmission's short tracker name: the label before the public suffix
// ("tracker.example.org" -> "example").
func sitename(announce string) string {
	u, err := url.Parse(announce)
	if err != nil || u.Hostname() == "" {
		return ""
	}
	labels := strings.Split(u.Hostname(), ".")
	if len(labels) >= 2 {
		return labels[len(labels)-2]
	}
	return labels[0]
}

func sortedByID(list []*engine.ManagedTorrent) []*engine.ManagedTorrent {
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

// torrentGet implements "torrent-get", including the "table" response format (rpc-version 16).
func (s *Server) torrentGet(args map[string]any) (map[string]any, error) {
	sel, err := s.selectTorrents(args)
	if err != nil {
		return nil, err
	}

	fields := allTorrentFields
	if raw, ok := args["fields"].([]any); ok {
		fields = make([]string, 0, len(raw))
		for _, f := range raw {
			// Unknown fields are ignored, as in Transmission.
			if name, ok := f.(string); ok && torrentFields[name] != nil {
				fields = append(fields, name)
			}
		}
	}

	queuePos := s.queuePositions()

	table, _ := args["format"].(string)
	var objects []map[string]any
	var rows [][]any
	if table == "table" {
		header := make([]any, len(fields))
		for i, f := range fields {
			header[i] = f
		}
		rows = append(rows, header)
	}

	for _, t := range sel.torrents {
		ctx := &fieldCtx{e: s.engine, t: t, st: t.Status(), queuePos: queuePos[t.ID]}
		if table == "table" {
			row := make([]any, len(fields))
			for i, f := range fields {
				row[i] = torrentFields[f](ctx)
			}
			rows = append(rows, row)
		} else {
			obj := make(map[string]any, len(fields))
			for _, f := range fields {
				obj[f] = torrentFields[f](ctx)
			}
			objects = append(objects, obj)
		}
	}

	out := map[string]any{}
	if table == "table" {
		out["torrents"] = rows
	} else {
		if objects == nil {
			objects = []map[string]any{}
		}
		out["torrents"] = objects
	}
	if sel.recentOnly {
		removed := sel.removed
		if removed == nil {
			removed = []int{}
		}
		out["removed"] = removed
	}
	return out, nil
}

// queuePositions maps torrent IDs to their effective queue positions.
func (s *Server) queuePositions() map[int]int {
	queuePos := make(map[int]int)
	for _, t := range s.engine.ListTorrents() {
		queuePos[t.ID] = t.Status().QueuePosition
	}
	return queuePos
}

// unsupportedTorrentKeys maps torrent-set/torrent-add arguments get-torrent does not implement
// to the torrent-get field reporting their effective value ("" when there is none: any
// non-empty value is a change).
var unsupportedTorrentKeys = map[string]string{
	"bandwidthPriority": "bandwidthPriority",
	"peer-limit":        "maxConnectedPeers",
	"trackerList":       "trackerList",
	"trackerAdd":        "",
	"trackerRemove":     "",
	"trackerReplace":    "",
	"cookies":           "",
}

// rejectUnsupportedTorrentKeys fails if args would change, for any of torrents, a setting
// get-torrent does not implement. Repeating the reported value, or an empty value, is accepted,
// as for session-set. A nil torrent stands for one being added (defaults apply).
func (s *Server) rejectUnsupportedTorrentKeys(args map[string]any, torrents []*engine.ManagedTorrent) error {
	queuePos := s.queuePositions()
	var bad []string
	for key, field := range unsupportedTorrentKeys {
		if v, ok := args[key]; ok && !isEmptyArg(v) && !s.matchesReported(key, field, v, torrents, queuePos) {
			bad = append(bad, key)
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		return fmt.Errorf("unsupported torrent settings: %s", strings.Join(bad, ", "))
	}
	return nil
}

// matchesReported reports whether v equals what every torrent reports for an unsupported key.
func (s *Server) matchesReported(key, field string, v any, torrents []*engine.ManagedTorrent, queuePos map[int]int) bool {
	if field == "" {
		return false
	}
	for _, t := range torrents {
		var reported any
		if t == nil {
			def, ok := torrentAddDefaults[key]
			if !ok {
				return false
			}
			reported = def
		} else {
			reported = torrentFields[field](&fieldCtx{e: s.engine, t: t, st: t.Status(), queuePos: queuePos[t.ID]})
		}
		if !sameValue(v, reported) {
			return false
		}
	}
	return true
}

// torrentAddDefaults are the values a new torrent reports for unsupported torrent-add keys.
var torrentAddDefaults = map[string]any{
	"bandwidthPriority": 0,
	"peer-limit":        engine.MaxPeersPerTorrent,
}

// isEmptyArg reports whether v is an empty string or list, which sets nothing.
func isEmptyArg(v any) bool {
	switch x := v.(type) {
	case string:
		return x == ""
	case []any:
		return len(x) == 0
	}
	return false
}

// torrentAdd implements "torrent-add": "filename" may be a local .torrent path, an http(s) URL
// or a magnet URI, and "metainfo" a base64-encoded .torrent. Torrents start immediately unless
// "paused" is true (or, when absent, start-added-torrents is off). Re-adding an existing torrent reports "torrent-duplicate".
func (s *Server) torrentAdd(args map[string]any) (map[string]any, error) {
	req := engine.AddRequest{}
	req.Filename, _ = args["filename"].(string)
	req.DownloadDir, _ = args["download-dir"].(string)
	if b64, _ := args["metainfo"].(string); b64 != "" && req.Filename == "" {
		data, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("invalid or corrupt torrent file")
		}
		req.Metainfo = data
	}
	if req.Filename == "" && len(req.Metainfo) == 0 {
		return nil, fmt.Errorf("no filename or metainfo specified")
	}
	if err := s.rejectUnsupportedTorrentKeys(args, []*engine.ManagedTorrent{nil}); err != nil {
		return nil, err
	}

	t, added, err := s.engine.Add(req)
	if err != nil {
		return nil, fmt.Errorf("invalid or corrupt torrent file: %v", err)
	}

	st := t.Status()
	info := map[string]any{"id": st.ID, "name": st.Name, "hashString": hex.EncodeToString(st.InfoHash[:])}
	if !added {
		return map[string]any{"torrent-duplicate": info}, nil
	}

	if hasFileArgs(args) && st.MetadataPercentComplete == 1 {
		// Magnets learn their file list later; Transmission ignores these for them too.
		if err := s.engine.SetFileSelection(t.ID, func(fs *engine.FileSelection) error {
			return applyFileArgs(args, fs)
		}); err != nil {
			_ = s.engine.RemoveTorrent(t.ID, false)
			return nil, err
		}
	}
	if rawLabels, ok := args["labels"].([]any); ok {
		var labels []string
		for _, item := range rawLabels {
			if s, ok := item.(string); ok {
				labels = append(labels, s)
			}
		}
		_ = s.engine.SetTorrentLabels(t.ID, labels)
	}
	if grp, ok := args["group"].(string); ok {
		_ = s.engine.SetTorrentGroup(t.ID, grp)
	}
	// Without an explicit "paused", the session's start-added-torrents decides.
	paused, ok := args["paused"].(bool)
	if !ok {
		paused = !s.engine.Settings().StartAddedTorrents
	}
	if !paused {
		_ = s.engine.StartTorrent(t.ID)
	}
	s.engine.RunAddedScript(t)
	_ = s.engine.SaveState()
	return map[string]any{"torrent-added": info}, nil
}

// torrentSearch searches online indexers for torrents matching "query".
func (s *Server) torrentSearch(args map[string]any) (map[string]any, error) {
	query, _ := args["query"].(string)
	query = strings.TrimSpace(query)
	if query == "" {
		return map[string]any{"results": []search.Result{}}, nil
	}
	if s.searchMgr == nil {
		return nil, fmt.Errorf("search manager not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	results, err := s.searchMgr.Search(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("search failed: %w", err)
	}
	if results == nil {
		results = []search.Result{}
	}
	return map[string]any{"results": results}, nil
}
