package client

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/shxntanu/rift/internal/scan"
	"github.com/shxntanu/rift/internal/transport"
)

// CopyOptions selects whole-file copy semantics for one or more local sources.
type CopyOptions struct {
	Sources   []string
	Recursive bool
	Preserve  bool
}

// copySources keeps source names separate from receiver paths. A single file
// may be renamed, and multiple inputs can come from unrelated directories.
type copySources struct {
	remote *remoteSource
	roots  map[string]string
	name   string
}

func (c *copySources) scan(ctx context.Context, opt *CopyOptions, filter *scan.Filter) (*scan.Result, error) {
	res := &scan.Result{}
	c.roots = make(map[string]string)
	for _, src := range opt.Sources {
		if transport.ParseEndpoint(src).Host != "" {
			return nil, fmt.Errorf("cannot mix local and remote sources: %q", src)
		}
		abs, err := filepath.Abs(src)
		if err != nil {
			return nil, err
		}
		base := filepath.Base(abs)
		if base == "/" || src == "" {
			return nil, fmt.Errorf("invalid source %q", src)
		}
		if _, ok := c.roots[base]; ok {
			return nil, fmt.Errorf("duplicate source name %q", base)
		}
		c.roots[base] = abs
		e, ok, err := scan.Lstat(abs, base)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("unsupported source %q", src)
		}
		if e.Kind != scan.KindDir {
			res.Entries = append(res.Entries, e)
			continue
		}
		if !opt.Recursive {
			return nil, fmt.Errorf("%s is a directory (use -r)", src)
		}
		tree, err := scan.Walk(ctx, abs, scan.Options{Filter: filter})
		if err != nil {
			return nil, err
		}
		for _, entry := range tree.Entries {
			entry.Path = filepath.Join(base, entry.Path)
			res.Entries = append(res.Entries, entry)
		}
		res.Warnings = append(res.Warnings, tree.Warnings...)
	}
	return res, nil
}

// resolve runs after both the local walk and the receiver's destination stat.
func (c *copySources) resolve(res *scan.Result, dst transport.Endpoint, preserve bool) error {
	if c.name != "" {
		if len(c.roots) != 1 {
			return fmt.Errorf("multiple sources require an existing destination directory")
		}
		for base, src := range c.roots {
			delete(c.roots, base)
			c.roots[c.name] = src
			for i, e := range res.Entries {
				res.Entries[i].Path = c.name + e.Path[len(base):]
			}
			break
		}
	}
	if dst.Host == "" && c.remote == nil {
		// Resolve parent aliases once per input. Comparing all pairs of source
		// and target paths makes a large shell glob unnecessarily expensive.
		sources := make(map[string]bool)
		targets := make(map[string]bool)
		dest, err := resolveMissing(dst.Path)
		if err != nil {
			return err
		}
		for name, src := range c.roots {
			parent, err := filepath.EvalSymlinks(filepath.Dir(src))
			if err != nil {
				return err
			}
			sources[filepath.Join(parent, filepath.Base(src))] = true
			targets[filepath.Join(dest, name)] = true
		}
		for path := range sources {
			if hasAncestor(path, targets) || targets[path] {
				return fmt.Errorf("source and destination overlap: %s", path)
			}
		}
		for path := range targets {
			if hasAncestor(path, sources) {
				return fmt.Errorf("source and destination overlap: %s", path)
			}
		}
	}
	now := time.Now().UnixNano()
	for i := range res.Entries {
		e := &res.Entries[i]
		// Never install setuid or setgid files supplied by a remote host.
		e.Mode &= 0o777
		if !preserve {
			e.Mtime = now
			e.Mode &= 0o755
		}
	}
	return nil
}

func (c *copySources) path(rel string) string {
	base, tail, _ := strings.Cut(rel, "/")
	return filepath.Join(c.roots[base], tail)
}

// copyPlan avoids sync's comparison maps. Without a receiver scan every file
// might exist, so always use a temporary file and rename after a complete write.
func (s *session) copyPlan(entries []scan.Entry) *plan {
	p := &plan{}
	for _, e := range entries {
		switch e.Kind {
		case scan.KindDir:
			p.mkdirs = append(p.mkdirs, e)
			p.dirMetas = append(p.dirMetas, metaUpdate{e.Path, e.Kind, e.Mode, e.Mtime})
		case scan.KindSymlink:
			p.symlinks = append(p.symlinks, s.newTask(e, false))
		case scan.KindFile:
			p.transfers = append(p.transfers, s.newTask(e, false))
			s.st.bytesTotal.Add(e.Size)
		}
	}
	sort.Slice(p.mkdirs, func(i, j int) bool { return p.mkdirs[i].Path < p.mkdirs[j].Path })
	sort.Slice(p.dirMetas, func(i, j int) bool { return p.dirMetas[i].path > p.dirMetas[j].path })
	s.st.filesTotal.Store(int64(len(p.transfers) + len(p.symlinks)))
	return p
}
