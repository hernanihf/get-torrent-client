package mse

import (
	"bytes"
	"io"
	"net"
	"sync"
	"testing"
)

func TestMSEHandshakeRC4(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	infoHash := [20]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	initialMsg := []byte("Initial BitTorrent Handshake payload bytes!")

	var wg sync.WaitGroup
	wg.Add(2)

	var initConn net.Conn
	var recvConn net.Conn
	var initErr, recvErr error
	var recvInfoHash [20]byte
	var recvPayload []byte

	// Initiator
	go func() {
		defer wg.Done()
		initConn, _, initErr = HandshakeInitiator(c1, infoHash, EncryptionPreferred, initialMsg)
	}()

	// Receiver
	go func() {
		defer wg.Done()
		findHash := func(req23 [20]byte, sBytes []byte) (*[20]byte, error) {
			// Test if matches our infoHash
			req2 := hash([]byte("req2"), infoHash[:])
			req3 := hash([]byte("req3"), sBytes)
			var expected [20]byte
			for i := 0; i < 20; i++ {
				expected[i] = req2[i] ^ req3[i]
			}
			if bytes.Equal(req23[:], expected[:]) {
				return &infoHash, nil
			}
			return nil, nil
		}
		recvConn, recvInfoHash, recvPayload, _, recvErr = HandshakeReceiver(c2, findHash, EncryptionPreferred)
	}()

	wg.Wait()

	if initErr != nil {
		t.Fatalf("initiator error: %v", initErr)
	}
	if recvErr != nil {
		t.Fatalf("receiver error: %v", recvErr)
	}
	if recvInfoHash != infoHash {
		t.Errorf("recvInfoHash = %x, want %x", recvInfoHash, infoHash)
	}
	if !bytes.Equal(recvPayload, initialMsg) {
		t.Errorf("recvPayload = %q, want %q", string(recvPayload), string(initialMsg))
	}

	// Verify bidirectional encrypted data transmission
	msgFromInit := []byte("hello from initiator over RC4")
	buf := make([]byte, len(msgFromInit))
	go func() {
		_, _ = initConn.Write(msgFromInit)
	}()

	if _, err := io.ReadFull(recvConn, buf); err != nil {
		t.Fatalf("recv read: %v", err)
	}
	if !bytes.Equal(buf, msgFromInit) {
		t.Errorf("got %q, want %q", string(buf), string(msgFromInit))
	}

	msgFromRecv := []byte("reply from receiver over RC4")
	buf2 := make([]byte, len(msgFromRecv))
	go func() {
		_, _ = recvConn.Write(msgFromRecv)
	}()

	if _, err := io.ReadFull(initConn, buf2); err != nil {
		t.Fatalf("init read: %v", err)
	}
	if !bytes.Equal(buf2, msgFromRecv) {
		t.Errorf("got %q, want %q", string(buf2), string(msgFromRecv))
	}
}

func TestMSEPlaintextFallback(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	// Peer sends regular BitTorrent handshake (first byte 19)
	plaintextHandshake := append([]byte{19}, []byte("BitTorrent protocol")...)

	var wg sync.WaitGroup
	wg.Add(2)

	var recvConn net.Conn
	var isMSE bool
	var recvErr error

	go func() {
		defer wg.Done()
		_, _ = c1.Write(plaintextHandshake)
	}()

	var readBuf []byte
	go func() {
		defer wg.Done()
		recvConn, _, _, isMSE, recvErr = HandshakeReceiver(c2, nil, EncryptionTolerated)
		if recvConn != nil {
			readBuf = make([]byte, len(plaintextHandshake))
			_, _ = io.ReadFull(recvConn, readBuf)
		}
	}()

	wg.Wait()

	if recvErr != nil {
		t.Fatalf("recvErr: %v", recvErr)
	}
	if isMSE {
		t.Errorf("expected isMSE = false for plaintext handshake")
	}

	if !bytes.Equal(readBuf, plaintextHandshake) {
		t.Errorf("got %q, want %q", string(readBuf), string(plaintextHandshake))
	}
}
