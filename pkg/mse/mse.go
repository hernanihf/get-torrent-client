package mse

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rc4"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
)

// BEP 0008 768-bit prime P and generator G (DH1024 / P768)
// P = 2^768 - 2^704 - 1 + 2^64 * { [2^638 pi] + 149686 }
var (
	Prime768Hex = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A3620FFFFFFFFFFFFFFFF"
	Prime768, _ = new(big.Int).SetString(Prime768Hex, 16)
	Generator   = big.NewInt(2)
)

const (
	CryptoPlaintext = 1 << 0
	CryptoRC4       = 1 << 1

	PublicKeyLen = 96 // 768 bits / 8 bytes
)

var (
	vcPattern = [8]byte{0, 0, 0, 0, 0, 0, 0, 0}
)

// CryptoProvide / CryptoSelect flags
type EncryptionMode string

const (
	EncryptionTolerated EncryptionMode = "tolerated" // Accept both, prefer RC4
	EncryptionPreferred EncryptionMode = "preferred" // Prefer RC4
	EncryptionRequired  EncryptionMode = "required"  // Reject plaintext
)

// Conn wraps a net.Conn with RC4 encryption if negotiated.
type Conn struct {
	net.Conn
	reader    io.Reader
	writer    io.Writer
	Encrypted bool
}

func (c *Conn) Read(b []byte) (int, error) {
	if c.reader != nil {
		return c.reader.Read(b)
	}
	return c.Conn.Read(b)
}

func (c *Conn) Write(b []byte) (int, error) {
	if c.writer != nil {
		return c.writer.Write(b)
	}
	return c.Conn.Write(b)
}

type cipherStream struct {
	r io.Reader
	w io.Writer
	c cipher.Stream
}

func newCipherReader(r io.Reader, c *rc4.Cipher) io.Reader {
	return &cipherReader{r: r, c: c}
}

type cipherReader struct {
	r io.Reader
	c *rc4.Cipher
}

func (cr *cipherReader) Read(b []byte) (int, error) {
	n, err := cr.r.Read(b)
	if n > 0 {
		cr.c.XORKeyStream(b[:n], b[:n])
	}
	return n, err
}

type cipherWriter struct {
	w io.Writer
	c *rc4.Cipher
}

func newCipherWriter(w io.Writer, c *rc4.Cipher) io.Writer {
	return &cipherWriter{w: w, c: c}
}

func (cw *cipherWriter) Write(b []byte) (int, error) {
	buf := make([]byte, len(b))
	cw.c.XORKeyStream(buf, b)
	return cw.w.Write(buf)
}

// GenerateDHKeyPair generates private key X (160 bits) and public key Y = G^X mod P.
func GenerateDHKeyPair() (priv *big.Int, pubBytes []byte, err error) {
	privBytes := make([]byte, 20) // 160 bits
	if _, err := rand.Read(privBytes); err != nil {
		return nil, nil, err
	}
	priv = new(big.Int).SetBytes(privBytes)
	pub := new(big.Int).Exp(Generator, priv, Prime768)

	raw := pub.Bytes()
	pubBytes = make([]byte, PublicKeyLen)
	// Right align in 96 bytes
	copy(pubBytes[PublicKeyLen-len(raw):], raw)
	return priv, pubBytes, nil
}

// ComputeSecret computes S = pub^priv mod P (96 bytes).
func ComputeSecret(pubBytes []byte, priv *big.Int) []byte {
	pub := new(big.Int).SetBytes(pubBytes)
	s := new(big.Int).Exp(pub, priv, Prime768)
	raw := s.Bytes()
	sBytes := make([]byte, PublicKeyLen)
	copy(sBytes[PublicKeyLen-len(raw):], raw)
	return sBytes
}

// ComputeHash computes SHA1 of the given byte slices.
func ComputeHash(data ...[]byte) [20]byte {
	return hash(data...)
}

func hash(data ...[]byte) [20]byte {
	h := sha1.New()
	for _, d := range data {
		h.Write(d)
	}
	var res [20]byte
	copy(res[:], h.Sum(nil))
	return res
}

// HandshakeInitiator performs outgoing MSE/PE handshake.
// Returns wrapped encrypted Conn, or plaintext Conn if fallback/selected.
func HandshakeInitiator(
	netConn net.Conn,
	infoHash [20]byte,
	mode EncryptionMode,
	initialPayload []byte,
) (net.Conn, []byte, error) {
	privA, yaBytes, err := GenerateDHKeyPair()
	if err != nil {
		return nil, nil, err
	}

	// Step 1: Send Ya + PadA (0..512 random bytes)
	padALen := 0
	buf := make([]byte, PublicKeyLen+padALen)
	copy(buf[:PublicKeyLen], yaBytes)

	// Step 2: Read Yb (96 bytes) + PadB asynchronously or in non-deadlocking order for net.Pipe
	type ybRes struct {
		yb  []byte
		err error
	}
	ybChan := make(chan ybRes, 1)
	go func() {
		yb := make([]byte, PublicKeyLen)
		_, err := io.ReadFull(netConn, yb)
		ybChan <- ybRes{yb: yb, err: err}
	}()

	if _, err := netConn.Write(buf); err != nil {
		return nil, nil, fmt.Errorf("initiator sending Ya: %w", err)
	}

	res := <-ybChan
	if res.err != nil {
		return nil, nil, fmt.Errorf("initiator reading Yb: %w", res.err)
	}
	ybBytes := res.yb

	// Compute Shared Secret S
	sBytes := ComputeSecret(ybBytes, privA)

	// Keys:
	// keyA = HASH('keyA', S, SKEY)
	// keyB = HASH('keyB', S, SKEY)
	keyA := hash([]byte("keyA"), sBytes, infoHash[:])
	keyB := hash([]byte("keyB"), sBytes, infoHash[:])

	cipherSend, err := rc4.NewCipher(keyA[:])
	if err != nil {
		return nil, nil, err
	}
	cipherRecv, err := rc4.NewCipher(keyB[:])
	if err != nil {
		return nil, nil, err
	}

	// Discard first 1024 bytes of RC4 output
	dummySend := make([]byte, 1024)
	cipherSend.XORKeyStream(dummySend, dummySend)
	dummyRecv := make([]byte, 1024)
	cipherRecv.XORKeyStream(dummyRecv, dummyRecv)

	// Step 3: Send HASH('req1', S) + HASH('req2', SKEY) XOR HASH('req3', S) +
	// ENCRYPT(VC + crypto_provide + len(PadC) + PadC + len(IA) + IA)
	req1 := hash([]byte("req1"), sBytes)
	req2 := hash([]byte("req2"), infoHash[:])
	req3 := hash([]byte("req3"), sBytes)
	req23 := make([]byte, 20)
	for i := 0; i < 20; i++ {
		req23[i] = req2[i] ^ req3[i]
	}

	cryptoProvide := uint32(CryptoRC4)
	if mode == EncryptionTolerated {
		cryptoProvide |= CryptoPlaintext
	}

	var payload bytes.Buffer
	payload.Write(vcPattern[:]) // VC (8 zeros)
	var cpBuf [4]byte
	binary.BigEndian.PutUint32(cpBuf[:], cryptoProvide)
	payload.Write(cpBuf[:])
	payload.Write([]byte{0, 0}) // len(PadC) = 0

	var iaLenBuf [2]byte
	binary.BigEndian.PutUint16(iaLenBuf[:], uint16(len(initialPayload)))
	payload.Write(iaLenBuf[:])
	payload.Write(initialPayload)

	encryptedPayload := make([]byte, payload.Len())
	cipherSend.XORKeyStream(encryptedPayload, payload.Bytes())

	sendMsg := make([]byte, 0, 40+len(encryptedPayload))
	sendMsg = append(sendMsg, req1[:]...)
	sendMsg = append(sendMsg, req23...)
	sendMsg = append(sendMsg, encryptedPayload...)

	if _, err := netConn.Write(sendMsg); err != nil {
		return nil, nil, fmt.Errorf("initiator sending req/payload: %w", err)
	}

	// Step 4: Synchronize on ENCRYPT(VC) from receiver
	// Receiver sends ENCRYPT(VC + crypto_select + len(PadD) + PadD)
	syncBuf := make([]byte, 1)
	vcMatch := 0
	readLimit := 616 // max search distance
	totalRead := 0

	for vcMatch < 8 && totalRead < readLimit {
		if _, err := io.ReadFull(netConn, syncBuf); err != nil {
			return nil, nil, fmt.Errorf("synchronizing on VC: %w", err)
		}
		totalRead++
		cipherRecv.XORKeyStream(syncBuf, syncBuf)
		if syncBuf[0] == 0 {
			vcMatch++
		} else {
			vcMatch = 0
		}
	}

	if vcMatch < 8 {
		return nil, nil, errors.New("initiator failed to sync on VC")
	}

	// Read crypto_select (4 bytes) + len(PadD) (2 bytes)
	var respHeader [6]byte
	if _, err := io.ReadFull(netConn, respHeader[:]); err != nil {
		return nil, nil, fmt.Errorf("reading crypto_select: %w", err)
	}
	cipherRecv.XORKeyStream(respHeader[:], respHeader[:])

	cryptoSelect := binary.BigEndian.Uint32(respHeader[:4])
	padDLen := binary.BigEndian.Uint16(respHeader[4:])

	if padDLen > 0 {
		padD := make([]byte, padDLen)
		if _, err := io.ReadFull(netConn, padD); err != nil {
			return nil, nil, fmt.Errorf("reading PadD: %w", err)
		}
		cipherRecv.XORKeyStream(padD, padD)
	}

	if cryptoSelect == CryptoPlaintext {
		if mode == EncryptionRequired {
			return nil, nil, errors.New("peer selected plaintext but encryption is required")
		}
		return netConn, nil, nil
	} else if cryptoSelect == CryptoRC4 {
		wrapped := &Conn{
			Conn:      netConn,
			reader:    newCipherReader(netConn, cipherRecv),
			writer:    newCipherWriter(netConn, cipherSend),
			Encrypted: true,
		}
		return wrapped, nil, nil
	}

	return nil, nil, fmt.Errorf("unsupported crypto_select: %d", cryptoSelect)
}

// HandshakeReceiver handles an inbound connection attempt that may be MSE or Plaintext.
// If the connection is plaintext BitTorrent handshake, it returns isMSE=false and the buffered bytes.
func HandshakeReceiver(
	netConn net.Conn,
	findInfoHash func(req23 [20]byte, sBytes []byte) (*[20]byte, error),
	mode EncryptionMode,
) (conn net.Conn, infoHash [20]byte, initialPayload []byte, isMSE bool, err error) {
	// Read first byte to distinguish MSE (random 96 bytes) vs Plaintext (19, "BitTorrent protocol")
	var firstByte [1]byte
	if _, err := io.ReadFull(netConn, firstByte[:]); err != nil {
		return nil, infoHash, nil, false, err
	}

	// If first byte is 19 (0x13), this is a standard plaintext BitTorrent handshake!
	if firstByte[0] == 19 {
		if mode == EncryptionRequired {
			return nil, infoHash, nil, false, errors.New("incoming plaintext rejected (encryption required)")
		}
		// Return buffered reader with first byte re-injected
		mr := io.MultiReader(bytes.NewReader(firstByte[:]), netConn)
		wrapped := &Conn{
			Conn:   netConn,
			reader: mr,
			writer: netConn,
		}
		return wrapped, infoHash, nil, false, nil
	}

	// Otherwise, proceed with MSE handshake as Receiver
	privB, ybBytes, err := GenerateDHKeyPair()
	if err != nil {
		return nil, infoHash, nil, true, err
	}

	// Read remaining 95 bytes of Ya
	yaBytes := make([]byte, PublicKeyLen)
	yaBytes[0] = firstByte[0]
	if _, err := io.ReadFull(netConn, yaBytes[1:]); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("reading Ya: %w", err)
	}

	// Send Yb (96 bytes) + PadB (0 bytes)
	if _, err := netConn.Write(ybBytes); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("sending Yb: %w", err)
	}

	// Compute S
	sBytes := ComputeSecret(yaBytes, privB)

	// Step 3: Synchronize on HASH('req1', S) after optional PadA (0..512 bytes)
	req1 := hash([]byte("req1"), sBytes)
	reqBuf := make([]byte, 20)
	if _, err := io.ReadFull(netConn, reqBuf); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("reading req1: %w", err)
	}
	if !bytes.Equal(reqBuf, req1[:]) {
		const maxPadA = 512
		var single [1]byte
		matched := false
		for i := 0; i < maxPadA; i++ {
			if _, err := io.ReadFull(netConn, single[:]); err != nil {
				return nil, infoHash, nil, true, fmt.Errorf("scanning req1 after PadA: %w", err)
			}
			copy(reqBuf, reqBuf[1:])
			reqBuf[19] = single[0]
			if bytes.Equal(reqBuf, req1[:]) {
				matched = true
				break
			}
		}
		if !matched {
			return nil, infoHash, nil, true, errors.New("req1 mismatch in MSE receiver")
		}
	}

	// Read req23 (20 bytes)
	var req23 [20]byte
	if _, err := io.ReadFull(netConn, req23[:]); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("reading req23: %w", err)
	}

	matchedHash, err := findInfoHash(req23, sBytes)
	if err != nil || matchedHash == nil {
		return nil, infoHash, nil, true, fmt.Errorf("unknown info_hash in MSE: %v", err)
	}
	infoHash = *matchedHash

	// Derive RC4 keys
	keyA := hash([]byte("keyA"), sBytes, infoHash[:])
	keyB := hash([]byte("keyB"), sBytes, infoHash[:])

	cipherRecv, err := rc4.NewCipher(keyA[:])
	if err != nil {
		return nil, infoHash, nil, true, err
	}
	cipherSend, err := rc4.NewCipher(keyB[:])
	if err != nil {
		return nil, infoHash, nil, true, err
	}

	// Discard first 1024 bytes
	dummy := make([]byte, 1024)
	cipherRecv.XORKeyStream(dummy, dummy)
	dummySend := make([]byte, 1024)
	cipherSend.XORKeyStream(dummySend, dummySend)

	// Read VC (8 bytes) + crypto_provide (4 bytes) + len(PadC) (2 bytes)
	var hdr [14]byte
	if _, err := io.ReadFull(netConn, hdr[:]); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("reading encrypted header: %w", err)
	}
	cipherRecv.XORKeyStream(hdr[:], hdr[:])

	if !bytes.Equal(hdr[:8], vcPattern[:]) {
		return nil, infoHash, nil, true, errors.New("VC pattern mismatch from initiator")
	}

	cryptoProvide := binary.BigEndian.Uint32(hdr[8:12])
	padCLen := binary.BigEndian.Uint16(hdr[12:14])

	if padCLen > 0 {
		padC := make([]byte, padCLen)
		if _, err := io.ReadFull(netConn, padC); err != nil {
			return nil, infoHash, nil, true, fmt.Errorf("reading PadC: %w", err)
		}
		cipherRecv.XORKeyStream(padC, padC)
	}

	// Read len(IA) (2 bytes)
	var iaLenBuf [2]byte
	if _, err := io.ReadFull(netConn, iaLenBuf[:]); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("reading len(IA): %w", err)
	}
	cipherRecv.XORKeyStream(iaLenBuf[:], iaLenBuf[:])
	iaLen := binary.BigEndian.Uint16(iaLenBuf[:])

	var ia []byte
	if iaLen > 0 {
		ia = make([]byte, iaLen)
		if _, err := io.ReadFull(netConn, ia); err != nil {
			return nil, infoHash, nil, true, fmt.Errorf("reading IA: %w", err)
		}
		cipherRecv.XORKeyStream(ia, ia)
	}

	// Select encryption mode
	cryptoSelect := uint32(CryptoRC4)
	if (cryptoProvide & CryptoRC4) == 0 {
		if (cryptoProvide & CryptoPlaintext) != 0 {
			if mode == EncryptionRequired {
				return nil, infoHash, nil, true, errors.New("initiator only provides plaintext, but encryption required")
			}
			cryptoSelect = CryptoPlaintext
		} else {
			return nil, infoHash, nil, true, errors.New("no common crypto mode found")
		}
	}

	// Send ENCRYPT(VC + crypto_select + len(PadD) + PadD)
	var resp bytes.Buffer
	resp.Write(vcPattern[:])
	var csBuf [4]byte
	binary.BigEndian.PutUint32(csBuf[:], cryptoSelect)
	resp.Write(csBuf[:])
	resp.Write([]byte{0, 0}) // len(PadD) = 0

	encResp := make([]byte, resp.Len())
	cipherSend.XORKeyStream(encResp, resp.Bytes())
	if _, err := netConn.Write(encResp); err != nil {
		return nil, infoHash, nil, true, fmt.Errorf("sending crypto response: %w", err)
	}

	if cryptoSelect == CryptoPlaintext {
		wrapped := &Conn{
			Conn:   netConn,
			reader: netConn,
			writer: netConn,
		}
		return wrapped, infoHash, ia, true, nil
	}

	wrapped := &Conn{
		Conn:      netConn,
		reader:    newCipherReader(netConn, cipherRecv),
		writer:    newCipherWriter(netConn, cipherSend),
		Encrypted: true,
	}
	return wrapped, infoHash, ia, true, nil
}
