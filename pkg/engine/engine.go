package engine

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/bandwidth"
	"github.com/hernanihf/get-torrent-client/pkg/blocklist"
	"github.com/hernanihf/get-torrent-client/pkg/dht"
	"github.com/hernanihf/get-torrent-client/pkg/lpd"
	"github.com/hernanihf/get-torrent-client/pkg/metadata"
	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
	"github.com/hernanihf/get-torrent-client/pkg/mse"
	"github.com/hernanihf/get-torrent-client/pkg/peer"
	"github.com/hernanihf/get-torrent-client/pkg/portfwd"
	"github.com/hernanihf/get-torrent-client/pkg/security"
	"github.com/hernanihf/get-torrent-client/pkg/storage"
	"github.com/hernanihf/get-torrent-client/pkg/tracker"
)

// TorrentState represents the current state of a managed torrent.
type TorrentState string

const (
	StateStopped     TorrentState = "stopped"
	StateQueued      TorrentState = "queued"
	StateDownloading TorrentState = "downloading"
	StateSeeding     TorrentState = "seeding"
	StateError       TorrentState = "error"
	StateChecking    TorrentState = "checking" // verifying local data (torrent-verify)
)

// ManagedTorrent wraps metadata, disk storage, and live connection state for a torrent.
//
// For torrents added from a magnet link, Meta initially holds only the info_hash and display name;
// Storage and PieceManager stay nil until the info dictionary is fetched from peers (BEP 0009).
// Fields that change after creation must be read under mu (see Status and components).
type ManagedTorrent struct {
	ID                int
	Meta              *metainfo.TorrentMeta
	TorrentPath       string
	MagnetURI         string
	Storage           *storage.Storage
	PieceManager      *storage.PieceManager
	State             TorrentState
	Downloaded        int64
	Uploaded          int64
	Left              int64
	Peers             []tracker.Peer
	ActivePeers       int
	LastError         string
	DownloadDir       string
	TargetDownloadDir string // final destination when downloading into IncompleteDir
	CorruptEver       int64  // bytes discarded because their piece failed SHA-1 verification
	AddedDate         time.Time
	DoneDate          time.Time
	SecurityStatus    string
	SecurityThreat    string
	SecurityScannedAt time.Time
	QueuePosition     int
	QueuedSeed        bool
	Labels            []string
	Group             string
	wantsToRun        bool
	bypassQueue       bool
	activeConns       []*peer.Conn
	dialing           map[string]bool // peer addresses with an outbound dial in progress
	stopChan          chan struct{}
	trackers          []string            // magnet trackers, used until metadata provides its own
	metadata          *metadata.Assembler // non-nil while metadata is being fetched
	metaReady         chan struct{}       // magnets only: closed once metadata is in place

	startDate        time.Time
	activityDate     time.Time
	stateSince       time.Time // when State last changed, for time accounting
	secondsDown      float64   // accumulated time spent downloading, excluding the current stint
	secondsSeed      float64   // accumulated time spent seeding, excluding the current stint
	down, up         rateMeter
	peerInfos        map[*peer.Conn]*peerInfo
	trackerRecords   map[string]*trackerRecord
	dht              dhtSchedule
	runGen           int           // incremented by every start and stop; results from older runs are dropped
	sendCompleted    bool          // the download finished during this run: trackers get "completed"
	reannounce       chan struct{} // wakes the discovery loop early (torrent-reannounce)
	discoveryWake    chan struct{} // an announce finished or became due; reschedule
	lastZeroPeerWake time.Time     // throttles discoveryWake when ActivePeers drops to 0
	rechoke          chan struct{} // wakes the choker early (interest changes, freed slots)
	recheck          float64       // torrent-verify progress, 0..1
	restartAfter     bool          // restart once verification finishes

	files       FileSelection // per-file wanted/priority; zero value means the default (all, normal)
	finished    bool          // stopped by a seeding limit (isFinished)
	timing      engineTiming  // the engine's, copied at start for the discovery schedule
	limits      TorrentLimits
	downLimiter *bandwidth.Limiter // per-torrent limiters; nil means unlimited
	upLimiter   *bandwidth.Limiter

	mu sync.RWMutex
}

// setStateLocked changes State, accounting time spent downloading/seeding. Caller holds t.mu.
func (t *ManagedTorrent) setStateLocked(s TorrentState) {
	now := time.Now()
	if !t.stateSince.IsZero() {
		switch t.State {
		case StateDownloading:
			t.secondsDown += now.Sub(t.stateSince).Seconds()
		case StateSeeding:
			t.secondsSeed += now.Sub(t.stateSince).Seconds()
		}
	}
	if s == StateSeeding && t.State != StateSeeding && t.DoneDate.IsZero() {
		t.DoneDate = now
	}
	t.State = s
	t.stateSince = now
}

// components returns the metadata-dependent parts of a torrent; pm and store are nil for a magnet
// that has not yet fetched its metadata.
func (t *ManagedTorrent) components() (*metainfo.TorrentMeta, *storage.PieceManager, *storage.Storage) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.Meta, t.PieceManager, t.Storage
}

// Error kinds reported with a torrent (values match Transmission's tr_stat_errtype).
const (
	ErrorNone         = 0
	ErrorTrackerError = 2 // peer discovery failing; the torrent keeps running and retrying
	ErrorLocal        = 3 // the torrent stopped because of a local problem
)

// TorrentStatus is a consistent snapshot of a torrent for reporting (e.g. RPC torrent-get).
type TorrentStatus struct {
	ID                      int
	Name                    string
	InfoHash                [20]byte
	State                   TorrentState
	TotalSize               int64
	PercentDone             float64 // 0..1, of the wanted pieces
	PercentComplete         float64 // 0..1, of all data, wanted or not
	SizeWhenDone            int64   // bytes of the wanted pieces
	MetadataPercentComplete float64 // 0..1
	RecheckProgress         float64 // 0..1
	Left                    int64
	HaveValid               int64 // verified bytes on disk
	Downloaded              int64 // payload bytes received, including discarded ones
	Uploaded                int64
	CorruptEver             int64
	RateDownload            int64 // B/s
	RateUpload              int64 // B/s
	ActivePeers             int
	PeersSendingToUs        int
	PeersGettingFromUs      int
	PeersFrom               map[PeerSource]int
	MagnetURI               string
	Error                   string
	ErrorKind               int
	DownloadDir             string
	TorrentFile             string
	PieceCount              int
	PieceSize               int64
	Private                 bool
	Comment                 string
	Creator                 string
	DateCreated             int64
	AddedDate               int64 // Unix seconds; 0 if unknown
	DoneDate                int64
	StartDate               int64
	ActivityDate            int64
	SecondsDownloading      int64
	SecondsSeeding          int64
	SecurityStatus          string
	SecurityThreat          string
	QueuePosition           int
	QueuedSeed              bool
	Labels                  []string
	Group                   string
}

func unix(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

// Status returns a race-free snapshot of the torrent's state.
func (t *ManagedTorrent) Status() TorrentStatus {
	now := time.Now()
	t.mu.RLock()
	meta := t.Meta
	st := TorrentStatus{
		ID:              t.ID,
		Name:            meta.Name,
		InfoHash:        meta.InfoHash,
		State:           t.State,
		TotalSize:       meta.TotalLength,
		RecheckProgress: t.recheck,
		Left:            t.Left,
		Downloaded:      t.Downloaded,
		Uploaded:        t.Uploaded,
		CorruptEver:     t.CorruptEver,
		ActivePeers:     t.ActivePeers,
		MagnetURI:       t.MagnetURI,
		Error:           t.LastError,
		DownloadDir:     t.DownloadDir,
		TorrentFile:     t.TorrentPath,
		PieceCount:      len(meta.Pieces),
		PieceSize:       meta.PieceLength,
		Private:         meta.Private,
		Comment:         meta.Comment,
		Creator:         meta.CreatedBy,
		DateCreated:     meta.CreationDate,
		AddedDate:       unix(t.AddedDate),
		DoneDate:        unix(t.DoneDate),
		StartDate:       unix(t.startDate),
		ActivityDate:    unix(t.activityDate),
		SecurityStatus:  t.SecurityStatus,
		SecurityThreat:  t.SecurityThreat,
		QueuePosition:   t.QueuePosition,
		QueuedSeed:      t.QueuedSeed,
		Labels:          append([]string(nil), t.Labels...),
		Group:           t.Group,
	}
	secDown, secSeed := t.secondsDown, t.secondsSeed
	if !t.stateSince.IsZero() {
		switch t.State {
		case StateDownloading:
			secDown += now.Sub(t.stateSince).Seconds()
		case StateSeeding:
			secSeed += now.Sub(t.stateSince).Seconds()
		}
	}
	st.SecondsDownloading, st.SecondsSeeding = int64(secDown), int64(secSeed)
	pm, asm := t.PieceManager, t.metadata
	t.mu.RUnlock()

	if st.Name == "" {
		st.Name = hex.EncodeToString(st.InfoHash[:])
	}
	if st.SecurityStatus == "" {
		st.SecurityStatus = security.StatusPending
	}
	switch {
	case st.Error == "":
	case st.State == StateError:
		st.ErrorKind = ErrorLocal
	default:
		st.ErrorKind = ErrorTrackerError
	}
	switch {
	case pm != nil:
		_, have := pm.Progress()
		wantedHave, wantedTotal := pm.WantedProgress()
		st.HaveValid = have
		st.SizeWhenDone = wantedTotal
		st.Left = wantedTotal - wantedHave
		st.PercentDone, st.PercentComplete = 1, 1
		if wantedTotal > 0 {
			st.PercentDone = float64(wantedHave) / float64(wantedTotal)
		}
		if st.TotalSize > 0 {
			st.PercentComplete = float64(have) / float64(st.TotalSize)
		}
		st.MetadataPercentComplete = 1
	case asm != nil:
		st.MetadataPercentComplete = asm.Progress()
	}

	st.RateDownload = t.down.rate(now)
	st.RateUpload = t.up.rate(now)
	st.PeersFrom = make(map[PeerSource]int)
	for _, p := range t.PeerList() {
		st.PeersFrom[p.Source]++
		if p.RateToClient > 0 {
			st.PeersSendingToUs++
		}
		if p.RateToPeer > 0 {
			st.PeersGettingFromUs++
		}
	}
	return st
}

// Engine orchestrates torrent downloads, peer connections, tracker announces, and session state.
type Engine struct {
	PeerID         [20]byte
	Port           uint16
	DownloadDir    string
	ConfigDir      string
	SpeedLimitDown int64 // KB/s, as in Transmission's speed-limit-down (not yet enforced)
	SpeedLimitUp   int64 // KB/s (not yet enforced)

	SpeedLimitDownEnabled bool
	SpeedLimitUpEnabled   bool

	// Alternative ("turtle") speed limits in KB/s, used instead of the above while enabled.
	AltSpeedDown        int64
	AltSpeedUp          int64
	AltSpeedEnabled     bool
	AltSpeedTimeEnabled bool
	AltSpeedTimeBegin   int // minutes from midnight (default 540 = 09:00)
	AltSpeedTimeEnd     int // minutes from midnight (default 1020 = 17:00)
	AltSpeedTimeDay     int // bitmask Sun=1..Sat=64 (default 127 = every day)

	groups map[string]*groupState

	// Session seeding limits (Transmission's seedRatioLimit and idle-seeding-limit).
	SeedRatioLimit          float64
	SeedRatioLimited        bool
	IdleSeedingLimit        int // minutes
	IdleSeedingLimitEnabled bool

	// PEXEnabled allows BEP 0011 peer exchange for public torrents.
	PEXEnabled bool
	// StartAddedTorrents starts torrents added without an explicit "paused" (Transmission's
	// start-added-torrents).
	StartAddedTorrents bool

	// Incomplete-dir and lifecycle script settings.
	IncompleteDir             string
	IncompleteDirEnabled      bool
	ScriptAddedEnabled        bool
	ScriptAddedFilename       string
	ScriptDoneEnabled         bool
	ScriptDoneFilename        string
	ScriptDoneSeedingEnabled  bool
	ScriptDoneSeedingFilename string

	// Queue settings (Transmission download-queue-* and seed-queue-*).
	DownloadQueueEnabled bool
	DownloadQueueSize    int
	SeedQueueEnabled     bool
	SeedQueueSize        int
	QueueStalledEnabled  bool
	QueueStalledMinutes  int

	// IP blocklist settings
	blocklistURL     string
	blocklistEnabled bool
	blocklist        *blocklist.Blocklist

	// Encryption settings (Transmission's encryption: "tolerated", "preferred", "required")
	Encryption string

	// Local Peer Discovery (BEP 0014) and UPnP Port Forwarding
	LPDEnabled            bool
	PortForwardingEnabled bool
	lpdSvc                *lpd.Service
	portMapping           *portfwd.Mapping
	portFwdBusy           bool

	// Session-wide limiters, kept in sync with the settings above by applyLimitsLocked.
	sessionDown      *bandwidth.Limiter
	sessionUp        *bandwidth.Limiter
	torrents         map[[20]byte]*ManagedTorrent
	mu               sync.RWMutex
	nextID           int
	listener         net.Listener
	listenerStopChan chan struct{}

	// DHT is the BEP 0005 node used for trackerless peer discovery; nil when disabled.
	DHT *dht.Server
	// DHT6 is the BEP 0032 IPv6 node, started alongside DHT when IPv6 is available; may be nil.
	DHT6 *dht.Server

	ctx    context.Context // cancelled by Close
	cancel context.CancelFunc

	stats      sessionStats
	cumulative CumulativeStats // totals from previous sessions (state.json)
	removed    []removedTorrent

	verifySem chan struct{} // held by the one torrent currently hashing its data

	saveMu sync.Mutex     // serializes SaveState (periodic and shutdown saves share the files)
	bg     sync.WaitGroup // background loops that Close waits for before stopping torrents

	securityScanner *security.Scanner

	timing engineTiming

	announceKey uint32         // tracker "key": identifies this client across IP changes
	stopping    sync.WaitGroup // "stopped" announces that Close waits for
}

// engineTiming holds the intervals tests may shorten. Each engine copies the package defaults
// when created, so a test changing them never races with goroutines of another engine.
type engineTiming struct {
	peerTick     time.Duration // per-peer housekeeping (peerTickInterval)
	pexEvery     time.Duration // between ut_pex messages to a peer (pexInterval)
	retry        time.Duration // re-query with no peers, first failure back-off (retryInterval)
	reannounce   time.Duration // DHT re-query (reannounceInterval)
	seedCheck    time.Duration // seeding limit checks (seedCheckInterval)
	blockTimeout time.Duration // max wait for an answered block request (BlockRequestTimeout)
}

func defaultTiming() engineTiming {
	return engineTiming{
		peerTick: peerTickInterval, pexEvery: pexInterval, retry: retryInterval,
		reannounce: reannounceInterval, seedCheck: seedCheckInterval,
		blockTimeout: BlockRequestTimeout,
	}
}

// removedTorrent remembers a removal for torrent-get's "recently-active" ids.
type removedTorrent struct {
	id int
	at time.Time
}

// NewEngine creates and initializes a BitTorrent engine.
func NewEngine(downloadDir string, port uint16) *Engine {
	var peerID [20]byte
	copy(peerID[:8], []byte("-GT0001-")) // Client prefix: Get-Torrent 0.0.1
	_, _ = rand.Read(peerID[8:])

	var key [4]byte
	_, _ = rand.Read(key[:])

	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{
		announceKey:          binary.BigEndian.Uint32(key[:]),
		timing:               defaultTiming(),
		AltSpeedDown:         50,
		AltSpeedUp:           50,
		AltSpeedTimeBegin:    540,
		AltSpeedTimeEnd:      1020,
		AltSpeedTimeDay:      127,
		groups:               make(map[string]*groupState),
		SeedRatioLimit:       2,
		IdleSeedingLimit:     30,
		PEXEnabled:           true,
		StartAddedTorrents:   true,
		DownloadQueueEnabled: true,
		DownloadQueueSize:    5,
		SeedQueueEnabled:     false,
		SeedQueueSize:        10,
		QueueStalledEnabled:  true,
		QueueStalledMinutes:  30,
		sessionDown:          bandwidth.NewLimiter(),
		sessionUp:            bandwidth.NewLimiter(),
		stats:                sessionStats{started: time.Now()},
		ctx:                  ctx,
		cancel:               cancel,
		PeerID:               peerID,
		Port:                 port,
		DownloadDir:          downloadDir,
		ConfigDir:            "./config",
		torrents:             make(map[[20]byte]*ManagedTorrent),
		nextID:               1,
		listenerStopChan:     make(chan struct{}),
		verifySem:            make(chan struct{}, 1),
		securityScanner:      security.NewScanner(security.DefaultConfig()),
		blocklist:            blocklist.New(),
		Encryption:           "tolerated",
	}
}

// AddTorrentFile loads a .torrent file, allocates disk storage, and registers it.
func (e *Engine) AddTorrentFile(path string) (*ManagedTorrent, error) {
	meta, err := metainfo.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening torrent file: %w", err)
	}
	return e.addMeta(meta, path, "")
}

// AddTorrentBytes registers a torrent from raw .torrent contents (e.g. RPC "metainfo").
// A copy is saved under ConfigDir so the torrent survives restarts.
func (e *Engine) AddTorrentBytes(data []byte) (*ManagedTorrent, error) {
	meta, err := metainfo.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("parsing torrent: %w", err)
	}
	path, err := e.saveTorrentFile(meta)
	if err != nil {
		return nil, err
	}
	return e.addMeta(meta, path, "")
}

// addMeta registers a torrent with known metadata; dir overrides the session download dir.
func (e *Engine) addMeta(meta *metainfo.TorrentMeta, path, dir string) (*ManagedTorrent, error) {
	return e.addMetaWithPaths(meta, path, dir, nil)
}

func (e *Engine) addMetaWithPaths(meta *metainfo.TorrentMeta, path, dir string, filePaths []string) (*ManagedTorrent, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if t, exists := e.torrents[meta.InfoHash]; exists {
		return t, nil
	}
	if dir == "" {
		dir = e.DownloadDir
	}
	targetDir := ""
	if e.IncompleteDirEnabled && e.IncompleteDir != "" && dir != e.IncompleteDir {
		targetDir = dir
		dir = e.IncompleteDir
	}

	store, err := storage.NewStorageWithPaths(dir, meta, filePaths)
	if err != nil {
		return nil, fmt.Errorf("allocating storage: %w", err)
	}

	pm := storage.NewPieceManager(meta, store)

	t := &ManagedTorrent{
		ID:                e.nextID,
		Meta:              meta,
		TorrentPath:       path,
		Storage:           store,
		PieceManager:      pm,
		State:             StateStopped,
		Downloaded:        0,
		Uploaded:          0,
		Left:              meta.TotalLength,
		DownloadDir:       dir,
		TargetDownloadDir: targetDir,
		AddedDate:         time.Now(),
		stopChan:          make(chan struct{}),
		reannounce:        make(chan struct{}, 1),
		discoveryWake:     make(chan struct{}, 1),
		rechoke:           make(chan struct{}, 1),
		limits:            defaultTorrentLimits(),
		downLimiter:       bandwidth.NewLimiter(),
		upLimiter:         bandwidth.NewLimiter(),
		QueuePosition:     len(e.torrents),
		wantsToRun:        false,
	}
	e.nextID++
	e.torrents[meta.InfoHash] = t
	e.reconcileQueueLocked()
	e.stats.filesAdded.Add(int64(len(meta.Files)))

	log.Printf("[Engine] Added torrent: %q (%d MB, %d pieces)",
		meta.Name, meta.TotalLength/(1024*1024), len(meta.Pieces))

	return t, nil
}

// GetTorrentByID returns a managed torrent by its unique integer ID.
func (e *Engine) GetTorrentByID(id int) *ManagedTorrent {
	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, t := range e.torrents {
		if t.ID == id {
			return t
		}
	}
	return nil
}

// StartTorrent begins tracker announcing and peer connections for a given torrent ID,
// respecting queue limits. It is the user's start: a torrent that already met its seed ratio gets that limit lifted.
func (e *Engine) StartTorrent(id int) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}
	if !t.running() {
		e.liftReachedRatio(t)
	}
	t.mu.Lock()
	t.wantsToRun = true
	t.bypassQueue = false
	t.mu.Unlock()

	e.ReconcileQueue()
	return nil
}

// StartTorrentNow starts a torrent immediately, bypassing queue limits.
func (e *Engine) StartTorrentNow(id int) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}
	if !t.running() {
		e.liftReachedRatio(t)
	}
	t.mu.Lock()
	t.wantsToRun = true
	t.bypassQueue = true
	t.mu.Unlock()

	e.ReconcileQueue()
	return nil
}

func (t *ManagedTorrent) running() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.State == StateDownloading || t.State == StateSeeding
}

// startTorrent starts t as it is (restored sessions, finished verifications).
func (e *Engine) startTorrent(t *ManagedTorrent) error {
	t.mu.Lock()
	t.wantsToRun = true
	if t.State == StateDownloading || t.State == StateSeeding {
		t.mu.Unlock()
		return nil // Already running
	}
	if t.State == StateChecking {
		t.restartAfter = true // start once verification finishes
		t.mu.Unlock()
		return nil
	}

	if t.PieceManager != nil && t.PieceManager.IsDone() {
		t.setStateLocked(StateSeeding)
	} else {
		t.setStateLocked(StateDownloading)
	}
	t.startDate = time.Now()
	t.LastError = ""
	t.sendCompleted = false
	t.finished = false
	t.timing = e.timing
	t.runGen++
	gen := t.runGen
	t.stopChan = make(chan struct{})
	stop := t.stopChan
	t.mu.Unlock()

	go e.runTorrent(t, stop, gen)
	go e.runChoker(t, stop)
	go e.runSeedLimits(t, stop)
	return nil
}

// StopTorrent pauses/stops a torrent and terminates all active peer connections.
func (e *Engine) StopTorrent(id int) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}

	t.mu.Lock()
	t.wantsToRun = false
	t.bypassQueue = false
	if t.State == StateStopped {
		t.mu.Unlock()
		return nil
	}
	if t.State == StateChecking {
		t.restartAfter = false // verification continues, but the torrent stays stopped
		t.mu.Unlock()
		return nil
	}

	t.setStateLocked(StateStopped)
	select {
	case <-t.stopChan:
		// already closed
	default:
		close(t.stopChan)
	}

	// Close all active peer connections
	for _, c := range t.activeConns {
		_ = c.Close()
	}
	t.activeConns = nil
	t.ActivePeers = 0
	name := t.Meta.Name
	stopped := t.stoppedAnnouncesLocked()
	t.mu.Unlock()

	e.sendStopped(t, stopped)
	log.Printf("[Engine] Stopped torrent: %q (ID: %d)", name, t.ID)

	e.ReconcileQueue()
	return nil
}

// RemoveTorrent removes a torrent from the engine, optionally deleting files from disk.
func (e *Engine) RemoveTorrent(id int, deleteFiles bool) error {
	t := e.GetTorrentByID(id)
	if t == nil {
		return fmt.Errorf("torrent with id %d not found", id)
	}

	// 1. Stop first
	_ = e.StopTorrent(id)

	meta, _, store := t.components()

	// 2. Remove from active map
	e.mu.Lock()
	delete(e.torrents, meta.InfoHash)
	e.removed = append(e.removed, removedTorrent{id: t.ID, at: time.Now()})
	e.reconcileQueueLocked()
	e.mu.Unlock()

	// 3. Close storage file handles
	if store != nil {
		_ = store.Close()
	}

	// 4. Optionally delete files from disk
	if deleteFiles && store != nil {
		for _, f := range store.Files {
			_ = os.Remove(f.FullPath)
		}
	}

	log.Printf("[Engine] Removed torrent: %q (ID: %d, deleteFiles: %v)", meta.Name, t.ID, deleteFiles)
	return nil
}

func (e *Engine) setError(t *ManagedTorrent, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Only flag an error if the torrent has not been stopped meanwhile.
	if t.State == StateDownloading || t.State == StateSeeding {
		t.setStateLocked(StateError)
		t.LastError = err.Error()
	}
}

// connectPeers dials peers that are not already connected or being dialed, within the peer limit.
func (e *Engine) connectPeers(t *ManagedTorrent, peers []tracker.Peer, source PeerSource) {
	for _, p := range peers {
		addr := p.String()
		if !t.startDial(p) {
			continue
		}
		go func(p tracker.Peer) {
			defer t.endDial(addr)
			e.connectPeer(t, p, source)
		}(p)
	}
}

// startDial reserves a dial slot for p, recording it in the known-peer list.
func (t *ManagedTorrent) startDial(p tracker.Peer) bool {
	addr := p.String()
	t.mu.Lock()
	defer t.mu.Unlock()

	known := false
	for _, kp := range t.Peers {
		if kp.String() == addr {
			known = true
			break
		}
	}
	if !known {
		t.Peers = append(t.Peers, p)
	}

	if t.dialing[addr] || t.ActivePeers+len(t.dialing) >= MaxPeersPerTorrent {
		return false
	}
	for _, c := range t.activeConns {
		if c.RemotePeer.String() == addr {
			return false
		}
	}
	if t.dialing == nil {
		t.dialing = make(map[string]bool)
	}
	t.dialing[addr] = true
	return true
}

func (t *ManagedTorrent) endDial(addr string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.dialing, addr)
}

// connectPeer dials one peer and runs its session until it disconnects.
func (e *Engine) connectPeer(t *ManagedTorrent, p tracker.Peer, source PeerSource) {
	if e.IsIPBlocked(p.IP) {
		return
	}
	meta, _, _ := t.components()
	e.mu.RLock()
	encMode := mse.EncryptionMode(e.Encryption)
	if encMode == "" {
		encMode = mse.EncryptionTolerated
	}
	e.mu.RUnlock()

	conn, err := peer.DialEncrypted(p, meta.InfoHash, e.PeerID, 8*time.Second, encMode)
	if err != nil {
		return
	}
	defer conn.Close()

	if !e.registerConn(t, conn, source) {
		return
	}
	defer e.unregisterConn(t, conn)

	log.Printf("[Engine] Connected to peer %s (PeerID: %x)", p.String(), conn.PeerID[:8])
	sendHaveState(t, conn)

	// Express interest in downloading (or in metadata, for magnets)
	_ = conn.SendInterested()

	e.handlePeerMessages(t, conn)
}

// registerConn adds a connection to the torrent's active set, enforcing the peer limit and
// de-duplicating by peer ID. It returns false if the connection must be dropped.
func (e *Engine) registerConn(t *ManagedTorrent, conn *peer.Conn, source PeerSource) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.State != StateDownloading && t.State != StateSeeding {
		return false
	}
	select {
	case <-t.stopChan:
		return false
	default:
	}
	for _, c := range t.activeConns {
		if c.PeerID == conn.PeerID {
			return false
		}
	}
	if t.ActivePeers >= MaxPeersPerTorrent {
		return false
	}
	t.ActivePeers++
	t.activeConns = append(t.activeConns, conn)

	pi := &peerInfo{
		addr:        conn.RemotePeer.String(),
		port:        int(conn.RemotePeer.Port),
		source:      source,
		incoming:    source == SourceIncoming,
		isEncrypted: conn.IsEncrypted,
		connected:   time.Now(),
		chokeReq:    make(chan bool, 1),
	}
	if conn.RemotePeer.IP != nil {
		pi.ip = conn.RemotePeer.IP.String()
	}
	if t.peerInfos == nil {
		t.peerInfos = make(map[*peer.Conn]*peerInfo)
	}
	t.peerInfos[conn] = pi
	return true
}

// peerInfoFor returns the reporting record of a registered connection.
func (t *ManagedTorrent) peerInfoFor(conn *peer.Conn) *peerInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.peerInfos[conn]
}

func (e *Engine) unregisterConn(t *ManagedTorrent, conn *peer.Conn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.peerInfos, conn)
	for i, c := range t.activeConns {
		if c == conn {
			t.activeConns = append(t.activeConns[:i], t.activeConns[i+1:]...)
			if t.ActivePeers > 0 {
				t.ActivePeers--
			}
			if !conn.AmChoking {
				t.requestRechoke() // an upload slot freed up
			}
			if t.ActivePeers == 0 && t.State == StateDownloading && time.Since(t.lastZeroPeerWake) >= 15*time.Second {
				t.lastZeroPeerWake = time.Now()
				select {
				case t.discoveryWake <- struct{}{}:
				default:
				}
			}
			return
		}
	}
}

func (e *Engine) broadcastHave(t *ManagedTorrent, pieceIndex int) {
	haveMsg := peer.FormatHave(pieceIndex)
	for _, c := range t.conns() {
		_ = c.SendMessage(haveMsg)
	}
}

func (e *Engine) broadcastCancel(t *ManagedTorrent, index, begin, length int, peerAddrs []string) {
	addrMap := make(map[string]bool, len(peerAddrs))
	for _, a := range peerAddrs {
		addrMap[a] = true
	}

	cancelMsg := peer.FormatCancel(index, begin, length)
	for _, c := range t.conns() {
		if addrMap[c.RemotePeer.String()] {
			_ = c.SendMessage(cancelMsg)
		}
	}
}

// conns returns a copy of the active connection list so callers can write without holding mu.
func (t *ManagedTorrent) conns() []*peer.Conn {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]*peer.Conn(nil), t.activeConns...)
}

// ListTorrents returns a snapshot list of all managed torrents.
func (e *Engine) ListTorrents() []*ManagedTorrent {
	e.mu.RLock()
	defer e.mu.RUnlock()

	list := make([]*ManagedTorrent, 0, len(e.torrents))
	for _, t := range e.torrents {
		list = append(list, t)
	}
	return list
}

// Close stops the peer listener and gracefully stops all managed torrents.
func (e *Engine) Close() error {
	var errs []error
	e.cancel()
	// Let an in-flight periodic save finish first, so it cannot persist torrents as stopped.
	e.bg.Wait()
	if err := e.StopListener(); err != nil {
		errs = append(errs, err)
	}
	e.mu.Lock()
	e.LPDEnabled = false
	e.PortForwardingEnabled = false
	e.applyNetworkExtensionsLocked()
	e.mu.Unlock()

	e.mu.RLock()
	ids := make([]int, 0, len(e.torrents))
	for _, t := range e.torrents {
		ids = append(ids, t.ID)
	}
	e.mu.RUnlock()

	for _, id := range ids {
		if err := e.StopTorrent(id); err != nil {
			errs = append(errs, err)
		}
	}
	// Let trackers know we are gone; each announce is bounded by stoppedAnnounceTimeout.
	e.stopping.Wait()

	for _, server := range e.dhtServers() {
		if err := server.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("errors closing engine: %v", errs)
	}
	return nil
}

// SecurityScanner returns the active security scanner instance.
func (e *Engine) SecurityScanner() *security.Scanner {
	return e.securityScanner
}

// ScanTorrent triggers a security analysis of all files belonging to t.
// If threats are detected, the configured ActionOnThreat is executed.
func (e *Engine) ScanTorrent(t *ManagedTorrent) security.Report {
	if e.securityScanner == nil {
		return security.Report{Status: security.StatusSkipped}
	}

	t.mu.Lock()
	t.SecurityStatus = security.StatusScanning
	storage := t.Storage
	name := ""
	if t.Meta != nil {
		name = t.Meta.Name
	}
	t.mu.Unlock()

	if storage == nil || len(storage.Files) == 0 {
		t.mu.Lock()
		t.SecurityStatus = security.StatusClean
		t.SecurityScannedAt = time.Now()
		t.mu.Unlock()
		return security.Report{Status: security.StatusClean, ScannedAt: time.Now()}
	}

	filePaths := make([]string, 0, len(storage.Files))
	for _, f := range storage.Files {
		filePaths = append(filePaths, f.FullPath)
	}

	log.Printf("[Security] Starting security scan for completed torrent %q (%d files)...", name, len(filePaths))
	rep := e.securityScanner.ScanFiles(filePaths)

	t.mu.Lock()
	t.SecurityStatus = rep.Status
	t.SecurityThreat = rep.ThreatName
	t.SecurityScannedAt = rep.ScannedAt
	t.mu.Unlock()

	if rep.Status == security.StatusThreatDetected {
		action := e.securityScanner.GetConfig().ActionOnThreat
		log.Printf("[Security] ⚠️ THREAT DETECTED in torrent %q: %s. Action configured: %s", name, rep.ThreatName, action)
		switch action {
		case security.ActionPause:
			log.Printf("[Security] 🛑 Action: Pausing torrent %q (ID %d) due to threat %q", name, t.ID, rep.ThreatName)
			_ = e.StopTorrent(t.ID)
		case security.ActionQuarantine:
			log.Printf("[Security] ☣️ Action: Quarantining infected files for torrent %q (ID %d)", name, t.ID)
			_ = e.StopTorrent(t.ID)
			for _, file := range rep.AffectedFiles {
				quarantinePath := file + ".quarantine"
				if err := os.Rename(file, quarantinePath); err == nil {
					log.Printf("[Security] Quarantined file: %s -> %s", file, quarantinePath)
				}
			}
		case security.ActionWarn:
			log.Printf("[Security] ⚠️ Action: Warning logged for torrent %q (ID %d), download continues", name, t.ID)
		}
	} else if rep.Status == security.StatusClean {
		log.Printf("[Security] ✅ Torrent %q verified clean.", name)
	}

	return rep
}
