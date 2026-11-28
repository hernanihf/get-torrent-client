package engine

import (
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/mse"
	"github.com/hernanihf/get-torrent-client/pkg/peer"
)

const (
	// MaxPeersPerTorrent defines the maximum concurrent peer connections per torrent.
	MaxPeersPerTorrent = 50

	// HandshakeTimeout defines the maximum duration allowed to complete the handshake.
	HandshakeTimeout = 5 * time.Second
)

// StartListener starts listening for incoming BitTorrent peer TCP connections.
func (e *Engine) StartListener() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.listener != nil {
		return nil // Already listening
	}

	l, err := net.Listen("tcp", fmt.Sprintf(":%d", e.Port))
	if err != nil {
		return fmt.Errorf("starting peer listener on port %d: %w", e.Port, err)
	}

	e.listener = l
	if tcpAddr, ok := l.Addr().(*net.TCPAddr); ok {
		e.Port = uint16(tcpAddr.Port)
	}
	e.listenerStopChan = make(chan struct{})

	log.Printf("[Engine] Peer listener active on port %d", e.Port)
	go e.listenLoop()
	return nil
}

// StopListener closes the active peer listener and terminates the accept loop.
func (e *Engine) StopListener() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.listener == nil {
		return nil
	}

	select {
	case <-e.listenerStopChan:
	default:
		close(e.listenerStopChan)
	}

	err := e.listener.Close()
	e.listener = nil
	log.Printf("[Engine] Peer listener stopped")
	return err
}

func (e *Engine) listenLoop() {
	e.mu.RLock()
	l := e.listener
	stopChan := e.listenerStopChan
	e.mu.RUnlock()

	if l == nil {
		return
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			select {
			case <-stopChan:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			return
		}

		go e.handleInboundConn(conn)
	}
}

func (e *Engine) handleInboundConn(netConn net.Conn) {
	// Blocklist check on inbound connection
	if tcpAddr, ok := netConn.RemoteAddr().(*net.TCPAddr); ok {
		if e.IsIPBlocked(tcpAddr.IP) {
			log.Printf("[Engine] Inbound connection rejected: %s is blocked by blocklist", tcpAddr.IP.String())
			_ = netConn.Close()
			return
		}
	}
	validate := func(infoHash [20]byte) bool {
		e.mu.RLock()
		t, exists := e.torrents[infoHash]
		e.mu.RUnlock()
		if !exists {
			return false
		}
		t.mu.RLock()
		defer t.mu.RUnlock()
		return t.State == StateDownloading || t.State == StateSeeding
	}

	findHash := func(req23 [20]byte, sBytes []byte) (*[20]byte, error) {
		e.mu.RLock()
		defer e.mu.RUnlock()
		req3 := mse.ComputeHash([]byte("req3"), sBytes)
		for hash := range e.torrents {
			req2 := mse.ComputeHash([]byte("req2"), hash[:])
			var expected [20]byte
			for i := 0; i < 20; i++ {
				expected[i] = req2[i] ^ req3[i]
			}
			if expected == req23 {
				h := hash
				return &h, nil
			}
		}
		return nil, errors.New("torrent not found for MSE incoming")
	}

	e.mu.RLock()
	encMode := mse.EncryptionMode(e.Encryption)
	if encMode == "" {
		encMode = mse.EncryptionTolerated
	}
	e.mu.RUnlock()

	conn, err := peer.AcceptHandshakeEncrypted(netConn, e.PeerID, HandshakeTimeout, validate, findHash, encMode)
	if err != nil {
		_ = netConn.Close()
		return
	}
	defer conn.Close()

	e.mu.RLock()
	t, exists := e.torrents[conn.InfoHash]
	e.mu.RUnlock()
	if !exists {
		return
	}

	// Enforces running state, peer-ID de-duplication and the per-torrent peer limit.
	if !e.registerConn(t, conn, SourceIncoming) {
		return
	}
	defer e.unregisterConn(t, conn)

	t.mu.RLock()
	isDownloading := t.State == StateDownloading
	t.mu.RUnlock()

	log.Printf("[Engine] Inbound peer connected: %s (PeerID: %x)", netConn.RemoteAddr().String(), conn.PeerID[:8])

	sendHaveState(t, conn)

	// Express interest if downloading
	if isDownloading {
		_ = conn.SendInterested()
	}

	e.handlePeerMessages(t, conn)
}
