package direct

import (
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

func dialTest(t *testing.T, l *Listener, offer Offer, slot int) (*Conn, error) {
	t.Helper()
	c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(l.Offer.Port))), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	s, err := Client(c, offer, slot)
	if err != nil {
		_ = c.Close()
	} else {
		t.Cleanup(func() { _ = s.Close() })
	}
	return s, err
}

func TestAuthenticationAndStreams(t *testing.T) {
	l, err := Listen(func(c *Conn) {
		_, _ = io.Copy(c, c)
		_ = c.CloseWrite()
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	other, err := Listen(func(c *Conn) {})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	wrong := l.Offer
	wrong.Certificate = other.Offer.Certificate
	if _, err := dialTest(t, l, wrong, 0); err == nil {
		t.Fatal("accepted unrelated server certificate")
	}
	bad := l.Offer
	bad.Key[0] ^= 1
	if _, err := dialTest(t, l, bad, 0); err == nil {
		t.Fatal("accepted wrong key")
	}
	// A failed authentication cannot consume a slot. Exercise all slots in
	// parallel, with messages spanning record boundaries and authenticated EOF.
	var wg sync.WaitGroup
	for slot := range Slots {
		wg.Go(func() {
			c, err := dialTest(t, l, l.Offer, slot)
			if err != nil {
				t.Error(err)
				return
			}
			if c.ConnectionState().Version != tls.VersionTLS13 {
				t.Error("expected TLS 1.3")
			}
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			want := bytes.Repeat([]byte{byte(slot)}, 128<<10+13)
			written := make(chan error, 1)
			go func() {
				_, err := c.Write(want)
				if err == nil {
					err = c.CloseWrite()
				}
				written <- err
			}()
			got, err := io.ReadAll(c)
			if err != nil || !bytes.Equal(got, want) {
				t.Errorf("slot %d: roundtrip: %v, length %d", slot, err, len(got))
			}
			if err := <-written; err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := dialTest(t, l, l.Offer, 0); err == nil {
		t.Fatal("accepted reused slot")
	}
}

func TestClosePendingHandshake(t *testing.T) {
	l, err := Listen(func(c *Conn) {})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(l.Offer.Port))))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = raw.Close() }()
	done := make(chan struct{})
	go func() { _ = l.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("listener close blocked on unauthenticated client")
	}
}
