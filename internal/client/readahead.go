package client

import (
	"io"
	"sync"

	"github.com/shxntanu/rift/internal/proto"
)

const (
	readers    = 24
	readBudget = 64 << 20
	readSlots  = 1024
)

var smallBufClasses = [...]int{
	4 << 10,
	16 << 10,
	64 << 10,
	256 << 10,
	proto.ChunkSize,
}

var smallBufPools [len(smallBufClasses)]sync.Pool

func init() {
	for i, sz := range smallBufClasses {
		sz := sz
		smallBufPools[i].New = func() any {
			b := make([]byte, sz)
			return &b
		}
	}
}

func getSmallBuf(size int64) ([]byte, *[]byte) {
	if size == 0 {
		return nil, nil
	}
	for i, sz := range smallBufClasses {
		if int(size) <= sz {
			bp := smallBufPools[i].Get().(*[]byte)
			return (*bp)[:size], bp
		}
	}
	return make([]byte, size), nil
}

func putSmallBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	c := cap(*bp)
	for i, sz := range smallBufClasses {
		if c == sz {
			smallBufPools[i].Put(bp)
			return
		}
	}
}

type smallRead struct {
	done chan struct{}
	data []byte
	bp   *[]byte
	err  error
	cost int64
}

// startReaders decouples filesystem latency from the connection count. The
// scheduler reserves bytes before submitting a read, including in-flight data.
func (s *session) startReaders() func() {
	q := make(chan job, readSlots)
	s.sched.mu.Lock()
	s.sched.readQ = q
	s.sched.mu.Unlock()
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			for j := range q {
				if s.sched.failed() == nil {
					buf, bp := getSmallBuf(j.f.e.Size)
					j.read.bp = bp
					if remote := s.copySrc.remote; remote != nil {
						_, j.read.err = remote.read(j.f.e.Path, buf, 0)
						j.read.data = buf
					} else {
						j.read.data, j.read.err = readSmall(s.localPath(j.f.e.Path), buf)
						// A short read must leave an existing destination intact.
						if s.opt.Copy != nil && j.read.err == nil && len(j.read.data) != len(buf) {
							j.read.err = io.ErrUnexpectedEOF
						}
					}
				}
				close(j.read.done)
			}
		})
	}
	return func() { close(q); wg.Wait() }
}

// prefetchLocked follows scheduler priority, and never waits for disk or space.
func (s *scheduler) prefetchLocked() bool {
	if s.readQ == nil || s.closed || s.err != nil {
		return false
	}
	added := false
	for _, q := range [][]job{s.urgent, s.big} {
		for i := range q {
			j := &q[i]
			if j.kind != jobPut || j.read != nil {
				continue
			}
			cost := max(j.f.e.Size, 4096)
			if s.readBytes+cost > readBudget || s.readCount == readSlots {
				return added
			}
			j.read = &smallRead{done: make(chan struct{}), cost: cost}
			s.readBytes += cost
			s.readCount++
			s.readQ <- *j // outstanding jobs, including readers, are capped at readSlots
			added = true
		}
	}
	for i := s.smallPrefetch; i < len(s.small); i++ {
		j := &s.small[i]
		if j.kind != jobPut || j.read != nil {
			s.smallPrefetch = i + 1
			continue
		}
		cost := max(j.f.e.Size, 4096)
		if s.readBytes+cost > readBudget || s.readCount == readSlots {
			return added
		}
		j.read = &smallRead{done: make(chan struct{}), cost: cost}
		s.readBytes += cost
		s.readCount++
		s.smallPrefetch = i + 1
		s.readQ <- *j // outstanding jobs, including readers, are capped at readSlots
		added = true
	}
	return added
}

func (s *scheduler) releaseRead(r *smallRead) {
	putSmallBuf(r.bp)
	r.bp = nil
	r.data = nil
	s.mu.Lock()
	s.readBytes -= r.cost
	s.readCount--
	if s.prefetchLocked() {
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}
