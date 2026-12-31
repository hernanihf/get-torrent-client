package lpd

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
)

// MulticastAddr is the BEP 0014 IPv4 Local Service Discovery multicast group and port.
const MulticastAddr = "239.192.152.143:6771"

// FormatMessage builds a BEP 0014 BT-SEARCH multicast announcement.
func FormatMessage(port uint16, infoHash [20]byte, cookie string) []byte {
	var b strings.Builder
	b.WriteString("BT-SEARCH * HTTP/1.1\r\n")
	b.WriteString("Host: ")
	b.WriteString(MulticastAddr)
	b.WriteString("\r\n")
	b.WriteString("Port: ")
	b.WriteString(strconv.Itoa(int(port)))
	b.WriteString("\r\n")
	b.WriteString("Infohash: ")
	b.WriteString(hex.EncodeToString(infoHash[:]))
	b.WriteString("\r\n")
	if cookie != "" {
		b.WriteString("cookie: ")
		b.WriteString(cookie)
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	return []byte(b.String())
}

// ParseMessage parses a BEP 0014 BT-SEARCH datagram, returning the announced TCP port,
// any 20-byte info-hashes, and optional cookie.
func ParseMessage(data []byte) (port uint16, infoHashes [][20]byte, cookie string, ok bool) {
	text := string(data)
	lines := strings.Split(text, "\r\n")
	if len(lines) == 1 {
		lines = strings.Split(text, "\n")
	}
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "BT-SEARCH ") {
		return 0, nil, "", false
	}

	var parsedPort int
	for _, line := range lines[1:] {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon < 0 {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(line[:colon]))
		val := strings.TrimSpace(line[colon+1:])
		switch key {
		case "port":
			p, err := strconv.Atoi(val)
			if err != nil || p <= 0 || p > 65535 {
				return 0, nil, "", false
			}
			parsedPort = p
		case "infohash":
			raw, err := hex.DecodeString(val)
			if err == nil && len(raw) == 20 {
				var ih [20]byte
				copy(ih[:], raw)
				infoHashes = append(infoHashes, ih)
			}
		case "cookie":
			cookie = val
		}
	}
	if parsedPort == 0 || len(infoHashes) == 0 {
		return 0, nil, "", false
	}
	return uint16(parsedPort), infoHashes, cookie, true
}

// Service listens for and emits BEP 0014 Local Service Discovery announcements.
type Service struct {
	mu     sync.Mutex
	conn   *net.UDPConn
	cancel context.CancelFunc
	cookie string
	onPeer func(infoHash [20]byte, ip net.IP, port uint16)
}

// New creates an LPD Service that invokes onPeer when a local peer announces a torrent.
func New(cookie string, onPeer func(infoHash [20]byte, ip net.IP, port uint16)) *Service {
	return &Service{cookie: cookie, onPeer: onPeer}
}

// Start joins the BEP 0014 multicast group and begins listening for announcements.
func (s *Service) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		return nil
	}

	addr, err := net.ResolveUDPAddr("udp4", MulticastAddr)
	if err != nil {
		return err
	}
	conn, err := net.ListenMulticastUDP("udp4", nil, addr)
	if err != nil {
		return fmt.Errorf("listening LPD multicast %s: %w", MulticastAddr, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	s.conn = conn
	s.cancel = cancel

	go s.readLoop(ctx, conn)
	return nil
}

// Stop closes the multicast listener.
func (s *Service) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
}

// Announce sends a BT-SEARCH multicast packet for infoHash on the given TCP peer port.
func (s *Service) Announce(port uint16, infoHash [20]byte) error {
	if port == 0 {
		return nil
	}
	addr, err := net.ResolveUDPAddr("udp4", MulticastAddr)
	if err != nil {
		return err
	}
	c, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		return err
	}
	defer c.Close()
	_, err = c.Write(FormatMessage(port, infoHash, s.cookie))
	return err
}

func (s *Service) readLoop(ctx context.Context, conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		n, src, err := conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		port, hashes, cookie, ok := ParseMessage(buf[:n])
		if !ok || (s.cookie != "" && cookie == s.cookie) {
			continue
		}
		if s.onPeer != nil && src != nil {
			for _, ih := range hashes {
				s.onPeer(ih, src.IP, port)
			}
		}
	}
}
