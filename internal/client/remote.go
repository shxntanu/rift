package client

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/shxntanu/rift/internal/proto"
	"github.com/shxntanu/rift/internal/scan"
	"github.com/shxntanu/rift/internal/transport"
)

// remoteSource owns a separate connection pool to the sending host. Each
// borrowed stream has one outstanding read. The destination scheduler owns
// the buffers, so a slow destination also limits reads on the source.
type remoteSource struct {
	s    *session
	idle chan *rconn
}

func (c *copySources) scanRemote(ctx context.Context, ep transport.Endpoint, opt Options, tr transport.Options) (*scan.Result, error) {
	if len(opt.Copy.Sources) != 1 {
		return nil, errors.New("use one remote source per copy")
	}
	base := path.Base(ep.Path)
	if base == "." || base == ".." || base == "/" || strings.HasPrefix(ep.Host, "-") {
		return nil, fmt.Errorf("specify a named remote source: %s", ep)
	}
	c.roots = map[string]string{base: ep.Path}
	s := &session{source: true, ctx: ctx, id: newSessionID(), start: time.Now(), debug: os.Getenv("RIFT_DEBUG") != "",
		opt:    Options{Dst: ep, Transport: tr, Log: tr.Log, Compress: opt.Compress, Conns: opt.Conns, Verbose: opt.Verbose},
		dialer: transport.NewDialer(ep, tr), sched: newScheduler()}
	c.remote.s = s
	ctrl, err := s.connect(ctx, false, 0, func() ([]string, error) { return nil, nil })
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", ep, err)
	}
	s.addConn(ctrl)
	entries, warnings, err := collectScan(ctrl, s.sched.abortCh)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", ep, err)
	}
	if len(warnings) != 0 {
		return nil, fmt.Errorf("source %s: %s", ep, warnings[0])
	}
	if err := validateSource(entries, opt.Copy.Recursive); err != nil {
		return nil, err
	}
	var size int64
	files := 0
	for i, e := range entries {
		entries[i].Path = path.Join(base, e.Path)
		if e.Kind == scan.KindFile {
			size += e.Size
			files++
		}
	}
	if !opt.DryRun {
		count := s.workerCount(size, files, 0)
		c.remote.idle = make(chan *rconn, count)
		c.remote.idle <- ctrl
		var wg sync.WaitGroup
		for i := 1; i < count; i++ {
			wg.Go(func() {
				rc, err := s.connect(ctx, true, i, nil)
				if err != nil {
					return // The primary can serve reads if an extra connection fails.
				}
				rc.optional.Store(false)
				rc.startRead()
				s.addConn(rc)
				c.remote.idle <- rc
			})
		}
		wg.Wait()
	}
	return &scan.Result{Entries: entries}, nil
}

// A source may only describe the requested root and its children. Validate
// the entire manifest before writing anything, including symlink ancestry.
func validateSource(entries []scan.Entry, recursive bool) error {
	if len(entries) == 0 || entries[0].Path != "" {
		return errors.New("missing source root")
	}
	if entries[0].Kind == scan.KindDir && !recursive {
		return errors.New("remote source is a directory (use -r)")
	}
	kinds := make(map[string]scan.Kind, len(entries))
	for i, e := range entries {
		unsafeName := i > 0 && (!fs.ValidPath(e.Path) || e.Path == ".")
		invalidKind := e.Kind < scan.KindFile || e.Kind > scan.KindSymlink
		if unsafeName || invalidKind || strings.ContainsRune(e.Path, 0) || kinds[e.Path] != 0 || e.Size < 0 {
			return fmt.Errorf("invalid remote entry %q", e.Path)
		}
		kinds[e.Path] = e.Kind
	}
	for _, e := range entries[1:] {
		if kinds[parentOf(e.Path)] != scan.KindDir {
			return fmt.Errorf("invalid parent of %q", e.Path)
		}
	}
	return nil
}

func (r *remoteSource) read(name string, buf []byte, off int64) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	var rc *rconn
	select {
	case rc = <-r.idle:
	case <-r.s.ctx.Done():
		return 0, r.s.ctx.Err()
	case <-r.s.sched.abortCh:
		return 0, r.s.sched.failed()
	}
	defer func() { r.idle <- rc }()
	// The first component is the destination name, possibly renamed by cp.
	_, rel, _ := strings.Cut(name, "/")
	rc.enc.Reset()
	rc.enc.Str(rel)
	rc.enc.Uvarint(uint64(off))
	rc.enc.Uvarint(uint64(len(buf)))
	if err := rc.pc.Send(proto.TReadRange, rc.enc.B); err != nil {
		return 0, err
	}
	if err := rc.pc.Flush(); err != nil {
		return 0, err
	}
	select {
	case data := <-rc.readData:
		if len(data) != len(buf) {
			return 0, fmt.Errorf("short remote read of %s", name)
		}
		return copy(buf, data), nil
	case <-rc.dead:
		if rc.rerr != nil {
			return 0, rc.rerr
		}
		return 0, errors.New("source disconnected")
	case <-r.s.ctx.Done():
		return 0, r.s.ctx.Err()
	}
}

func (r *remoteSource) close() {
	if r.s == nil {
		return
	}
	for _, rc := range r.s.liveConns() {
		_ = rc.close()
	}
	_ = r.s.dialer.Close()
}
