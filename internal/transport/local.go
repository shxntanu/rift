package transport

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/shxntanu/rift/internal/proto"
	"github.com/shxntanu/rift/internal/server"
)

const localPipeSize = 2 << 20

var localPipePool = sync.Pool{
	New: func() any {
		b := make([]byte, localPipeSize)
		return &b
	},
}

// memPipe is a bounded in-memory ring-buffer pipe providing directional EOF
// and zero-syscall local transport between the in-process client and server.
type memPipe struct {
	mu          sync.Mutex
	cond        *sync.Cond
	bp          *[]byte
	buf         []byte
	rpos        int
	wpos        int
	count       int
	readClosed  bool
	writeClosed bool
	active      int
}

func newMemPipe() *memPipe {
	bp := localPipePool.Get().(*[]byte)
	p := &memPipe{bp: bp, buf: *bp}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *memPipe) maybeFreeLocked() {
	if p.readClosed && p.writeClosed && p.active == 0 && p.bp != nil {
		localPipePool.Put(p.bp)
		p.bp = nil
		p.buf = nil
	}
}

func (p *memPipe) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	p.mu.Lock()
	p.active++
	defer func() {
		p.active--
		p.maybeFreeLocked()
		p.mu.Unlock()
	}()
	for p.count == 0 && !p.writeClosed && !p.readClosed {
		p.cond.Wait()
	}
	if p.readClosed {
		return 0, io.ErrClosedPipe
	}
	if p.count == 0 {
		return 0, io.EOF
	}
	n := min(len(dst), p.count)
	first := min(n, len(p.buf)-p.rpos)
	copy(dst, p.buf[p.rpos:p.rpos+first])
	if first < n {
		copy(dst[first:], p.buf[:n-first])
	}
	p.rpos = (p.rpos + n) % len(p.buf)
	wasFull := p.count == len(p.buf)
	p.count -= n
	if wasFull {
		p.cond.Broadcast()
	}
	return n, nil
}

func (p *memPipe) Write(src []byte) (int, error) {
	if len(src) == 0 {
		return 0, nil
	}
	p.mu.Lock()
	p.active++
	defer func() {
		p.active--
		p.maybeFreeLocked()
		p.mu.Unlock()
	}()
	written := 0
	for len(src) > 0 {
		for p.count == len(p.buf) && !p.readClosed && !p.writeClosed {
			p.cond.Wait()
		}
		if p.readClosed || p.writeClosed {
			return written, io.ErrClosedPipe
		}
		space := len(p.buf) - p.count
		n := min(len(src), space)
		first := min(n, len(p.buf)-p.wpos)
		copy(p.buf[p.wpos:p.wpos+first], src[:first])
		if first < n {
			copy(p.buf[:n-first], src[first:n])
		}
		p.wpos = (p.wpos + n) % len(p.buf)
		wasEmpty := p.count == 0
		p.count += n
		written += n
		src = src[n:]
		if wasEmpty {
			p.cond.Broadcast()
		}
	}
	return written, nil
}

func (p *memPipe) CloseRead() error {
	p.mu.Lock()
	p.readClosed = true
	p.cond.Broadcast()
	p.maybeFreeLocked()
	p.mu.Unlock()
	return nil
}

func (p *memPipe) CloseWrite() error {
	p.mu.Lock()
	p.writeClosed = true
	p.cond.Broadcast()
	p.maybeFreeLocked()
	p.mu.Unlock()
	return nil
}

type pipeReader struct{ p *memPipe }

func (r pipeReader) Read(p []byte) (int, error) { return r.p.Read(p) }
func (r pipeReader) Close() error               { return r.p.CloseRead() }

type pipeWriter struct{ p *memPipe }

func (w pipeWriter) Write(p []byte) (int, error) { return w.p.Write(p) }
func (w pipeWriter) Close() error                { return w.p.CloseWrite() }

// Bounded in-memory pipes provide directional EOF and pipelined handshakes
// without kernel pipe syscall overhead.
func (d *Dialer) local(ctx context.Context) (*Conn, error) {
	c2s := newMemPipe()
	s2c := newMemPipe()
	write := pipeWriter{c2s}
	read := pipeReader{s2c}
	rw := &localStream{in: c2s, out: s2c}
	done := make(chan error, 1)
	c := &Conn{stdin: write, stdout: read, d: d, wait: func() error { return <-done }}
	c.stop = context.AfterFunc(ctx, func() {
		_ = write.Close()
		_ = read.Close()
		_ = rw.Close()
	})
	go func() {
		err := server.ServeContext(ctx, rw)
		_ = rw.Close()
		done <- err
	}()
	var magic [len(proto.Magic)]byte
	if _, err := io.ReadFull(c, magic[:]); err != nil {
		_ = c.Close()
		return nil, errors.Join(err, ctx.Err())
	}
	return c, nil
}

type localStream struct {
	in  *memPipe
	out *memPipe
}

func (s *localStream) Read(p []byte) (int, error)  { return s.in.Read(p) }
func (s *localStream) Write(p []byte) (int, error) { return s.out.Write(p) }
func (s *localStream) CloseWrite() error           { return s.out.CloseWrite() }
func (s *localStream) Close() error {
	return errors.Join(s.in.CloseRead(), s.out.CloseWrite())
}
