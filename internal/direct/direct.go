// Package direct authenticates TLS 1.3 data streams using credentials sent over SSH.
package direct

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"sync"
	"time"
)

const (
	// Slots limits the number of connections per transfer.
	Slots = 32
	// Timeout bounds each connection attempt and authentication exchange.
	Timeout = 5 * time.Second
)

// Conn carries Rift frames after both peers have authenticated.
type Conn = tls.Conn

// Offer is passed over the authenticated SSH stream, never over plain TCP.
type Offer struct {
	Port        uint16
	Key         [32]byte // client credential
	Certificate []byte   // DER of the only trusted server certificate
}

// Listener lives only as long as the SSH control session that created it.
type Listener struct {
	Offer  Offer
	ln     net.Listener
	config *tls.Config
	mu     sync.Mutex
	used   [Slots]bool
	active map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
	done   chan struct{}
}

// Listen opens an ephemeral port. serve runs only after mutual authentication.
func Listen(serve func(*Conn)) (*Listener, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	// Each listener has its own trust anchor. No DNS lookup or public CA is involved.
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"rift.invalid"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, priv)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return nil, err
	}
	l := &Listener{ln: ln, active: make(map[net.Conn]struct{}), done: make(chan struct{})}
	l.config = &tls.Config{MinVersion: tls.VersionTLS13, SessionTicketsDisabled: true,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}}
	l.Offer.Certificate = der
	l.Offer.Port = uint16(ln.Addr().(*net.TCPAddr).Port)
	if _, err := rand.Read(l.Offer.Key[:]); err != nil {
		_ = ln.Close()
		return nil, err
	}
	l.wg.Go(func() {
		// Bound unauthenticated sockets and handshake work as well as sessions.
		sem := make(chan struct{}, Slots)
		for {
			select {
			case sem <- struct{}{}:
			case <-l.done:
				return
			}
			c, err := ln.Accept()
			if err != nil {
				<-sem
				return
			}
			l.mu.Lock()
			if l.closed {
				l.mu.Unlock()
				_ = c.Close()
				<-sem
				return
			}
			l.active[c] = struct{}{}
			l.mu.Unlock()
			l.wg.Go(func() {
				defer func() {
					_ = c.Close()
					l.mu.Lock()
					delete(l.active, c)
					l.mu.Unlock()
					<-sem
				}()
				secure, err := l.authenticate(c)
				if err == nil {
					serve(secure)
				}
			})
		}
	})
	return l, nil
}

// Close stops accepts and all authenticated or pending connections, then joins.
func (l *Listener) Close() error {
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.done)
		_ = l.ln.Close()
		for c := range l.active {
			_ = c.Close()
		}
	}
	l.mu.Unlock()
	l.wg.Wait()
	return nil
}

func (l *Listener) authenticate(raw net.Conn) (*Conn, error) {
	if err := raw.SetDeadline(time.Now().Add(Timeout)); err != nil {
		return nil, err
	}
	c := tls.Server(raw, l.config)
	var auth [33]byte
	if _, err := io.ReadFull(c, auth[:]); err != nil {
		return nil, err
	}
	slot := auth[0]
	if slot >= Slots || subtle.ConstantTimeCompare(auth[1:], l.Offer.Key[:]) != 1 {
		return nil, errors.New("direct authentication failed")
	}
	l.mu.Lock()
	used := l.used[slot]
	l.used[slot] = true
	l.mu.Unlock()
	if used {
		return nil, errors.New("direct slot already used")
	}
	if _, err := c.Write(auth[:1]); err != nil {
		return nil, err
	}
	return c, c.SetDeadline(time.Time{})
}

// Client verifies the SSH-provided certificate before sending the slot and
// client credential. Callers close the socket if authentication fails.
func Client(raw net.Conn, offer Offer, slot int) (*Conn, error) {
	if slot < 0 || slot >= Slots {
		return nil, errors.New("invalid direct slot")
	}
	if err := raw.SetDeadline(time.Now().Add(Timeout)); err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(offer.Certificate)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	c := tls.Client(raw, &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: "rift.invalid"})
	if _, err := c.Write(append([]byte{byte(slot)}, offer.Key[:]...)); err != nil {
		return nil, err
	}
	var ack [1]byte
	if _, err := io.ReadFull(c, ack[:]); err != nil {
		return nil, err
	}
	if ack[0] != byte(slot) {
		return nil, errors.New("direct slot rejected")
	}
	return c, c.SetDeadline(time.Time{})
}
