package engine

import (
	"context"
	"encoding/hex"
	"log"
	"net"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/lpd"
	"github.com/hernanihf/get-torrent-client/pkg/portfwd"
	"github.com/hernanihf/get-torrent-client/pkg/tracker"
)

// applyNetworkExtensionsLocked starts/stops LPD and port forwarding to match Engine flags.
// Caller holds e.mu.
func (e *Engine) applyNetworkExtensionsLocked() {
	if e.LPDEnabled {
		if e.lpdSvc == nil {
			cookie := hex.EncodeToString(e.PeerID[:8])
			e.lpdSvc = lpd.New(cookie, func(infoHash [20]byte, ip net.IP, port uint16) {
				e.onLPDPeer(infoHash, ip, port)
			})
			if err := e.lpdSvc.Start(); err != nil {
				log.Printf("[Engine] LPD start failed: %v", err)
			} else {
				log.Printf("[Engine] LPD active on %s", lpd.MulticastAddr)
			}
		}
	} else if e.lpdSvc != nil {
		e.lpdSvc.Stop()
		e.lpdSvc = nil
	}

	if e.PortForwardingEnabled && e.portMapping == nil && e.Port > 0 && !e.portFwdBusy {
		e.portFwdBusy = true
		port := e.Port
		go func() {
			ctx, cancel := context.WithTimeout(e.ctx, 5*time.Second)
			defer cancel()
			m, err := portfwd.DiscoverAndForward(ctx, port)
			e.mu.Lock()
			e.portFwdBusy = false
			if err == nil && e.PortForwardingEnabled {
				e.portMapping = &m
				log.Printf("[Engine] UPnP port forwarding active on port %d", port)
			}
			e.mu.Unlock()
		}()
	} else if !e.PortForwardingEnabled && e.portMapping != nil {
		m := *e.portMapping
		e.portMapping = nil
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = portfwd.DeleteMapping(ctx, m)
		}()
	}
}

func (e *Engine) onLPDPeer(infoHash [20]byte, ip net.IP, port uint16) {
	if e.IsIPBlocked(ip) {
		return
	}
	e.mu.RLock()
	t, ok := e.torrents[infoHash]
	e.mu.RUnlock()
	if !ok || !t.running() {
		return
	}
	meta, _, _ := t.components()
	if meta.Private {
		return
	}
	e.connectPeers(t, []tracker.Peer{{IP: ip, Port: port}}, SourceTracker)
}

// announceLPD emits a BEP 0014 local multicast announcement for non-private torrents.
func (e *Engine) announceLPD(t *ManagedTorrent) {
	e.mu.RLock()
	enabled := e.LPDEnabled
	svc := e.lpdSvc
	port := e.Port
	e.mu.RUnlock()
	if !enabled || svc == nil || port == 0 {
		return
	}
	meta, _, _ := t.components()
	if meta.Private {
		return
	}
	_ = svc.Announce(port, meta.InfoHash)
}
