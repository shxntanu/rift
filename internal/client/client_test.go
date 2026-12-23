package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shxntanu/rift/internal/scan"
	"github.com/shxntanu/rift/internal/transport"
)

func TestRunSync(t *testing.T) {
	for _, compression := range []int{0, 1} {
		t.Run(fmt.Sprintf("compression=%d", compression), func(t *testing.T) {
			src, dst := t.TempDir(), t.TempDir()
			write := func(rel string, data []byte) {
				t.Helper()
				abs := filepath.Join(src, rel)
				if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(abs, data, 0o640); err != nil {
					t.Fatal(err)
				}
			}
			write("nested/deeper/data", []byte("new directories"))
			write("large", bytes.Repeat([]byte("range transfer data\n"), 700000))
			write("was-file", []byte("replace with directory"))
			write("was-directory/child", []byte("replace with link"))
			for i := range 300 {
				write(fmt.Sprintf("small/%03d", i), []byte("small file"))
			}
			if err := os.MkdirAll(filepath.Join(src, "empty/nested"), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("../../large", filepath.Join(src, "nested/deeper/link")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("large", filepath.Join(src, "was-link")); err != nil {
				t.Fatal(err)
			}
			opt := Options{Src: src, Dst: transport.Endpoint{Path: dst}, Conns: 4,
				Compress: compression, Delete: true, DeltaMin: 128 << 10, Log: io.Discard}
			var progress Progress
			opt.Rich = true
			opt.OnProgress = func(p Progress) { progress = p }
			run := func() *Summary {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				sum, err := Run(ctx, opt)
				if err != nil {
					t.Fatal(err)
				}
				if sum.ErrorCount != 0 {
					t.Fatalf("remote errors: %v", sum.Errors)
				}
				if progress.Phase != "Finishing" || progress.FilesDone != progress.FilesTotal ||
					progress.BytesDone != sum.Bytes || progress.BytesTotal != sum.Bytes || progress.Failed != 0 {
					t.Fatalf("incomplete progress: %+v, summary: %+v", progress, sum)
				}
				assertSameTree(t, src, dst)
				return sum
			}
			run()
			if sum := run(); sum.Transferred != 0 || sum.MetaOnly != 0 || sum.Deleted != 0 || sum.Conns != 1 {
				t.Fatalf("no-op summary: %+v", sum)
			}

			// Type replacements must retain their barrier even with warmed workers.
			if err := os.Remove(filepath.Join(src, "was-file")); err != nil {
				t.Fatal(err)
			}
			write("was-file/deep/child", []byte("file became directory"))
			if err := os.RemoveAll(filepath.Join(src, "was-directory")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("large", filepath.Join(src, "was-directory")); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(filepath.Join(src, "was-link")); err != nil {
				t.Fatal(err)
			}
			write("was-link", []byte("link became file"))
			if err := os.RemoveAll(filepath.Join(src, "empty")); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(filepath.Join(src, "small/000")); err != nil {
				t.Fatal(err)
			}
			// Change a large file without changing its size, exercising delta writes.
			fh, err := os.OpenFile(filepath.Join(src, "large"), os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fh.WriteAt([]byte("edited"), 6<<20); err != nil {
				_ = fh.Close()
				t.Fatal(err)
			}
			if err := fh.Close(); err != nil {
				t.Fatal(err)
			}
			if sum := run(); sum.Deleted != 3 {
				t.Fatalf("expected three deletes, got %+v", sum)
			}
			run()
		})
	}
}

func TestRunDirectoriesOnly(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "one/two/three"), 0o750); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(1600000000, 123456789)
	for _, rel := range []string{"one/two/three", "one/two", "one", ""} {
		if err := os.Chtimes(filepath.Join(src, rel), mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sum, err := Run(ctx, Options{Src: src, Dst: transport.Endpoint{Path: dst}, Compress: 1, Conns: 4, Log: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ErrorCount != 0 {
		t.Fatalf("remote errors: %v", sum.Errors)
	}
	assertSameTree(t, src, dst)
}

func assertSameTree(t *testing.T, src, dst string) {
	t.Helper()
	filter, err := scan.NewFilter(nil)
	if err != nil {
		t.Fatal(err)
	}
	local, err := scan.Walk(context.Background(), src, scan.Options{Filter: filter})
	if err != nil {
		t.Fatal(err)
	}
	remote, err := scan.Walk(context.Background(), dst, scan.Options{Filter: filter})
	if err != nil {
		t.Fatal(err)
	}
	if len(local.Warnings)+len(remote.Warnings) != 0 {
		t.Fatalf("scan warnings: %v, %v", local.Warnings, remote.Warnings)
	}
	if len(local.Entries) != len(remote.Entries) {
		t.Fatalf("entry counts: local %d, remote %d", len(local.Entries), len(remote.Entries))
	}
	rmap := make(map[string]scan.Entry, len(remote.Entries))
	for _, e := range remote.Entries {
		rmap[e.Path] = e
	}
	for _, e := range local.Entries {
		got, ok := rmap[e.Path]
		// Symlink permissions are not carried by TSymlink; on macOS their
		// creation mode also depends on the process umask.
		if e.Kind == scan.KindSymlink {
			got.Mode = e.Mode
		}
		if !ok || got != e {
			t.Fatalf("entry %q: local %+v, remote %+v", e.Path, e, got)
		}
		if e.Kind == scan.KindFile {
			want, err := os.ReadFile(filepath.Join(src, e.Path))
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(dst, e.Path))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(want, got) {
				t.Fatalf("file contents differ: %s", e.Path)
			}
		}
	}
}

func TestSkipDelta(t *testing.T) {
	for _, tc := range []struct {
		name          string
		path          string
		local, remote int64
		want          bool
	}{
		{"git-midx", ".git/objects/pack/multi-pack-index", 10 << 20, 10 << 20, true},
		{"bare-midx", "objects/pack/multi-pack-index", 10 << 20, 10 << 20, true},
		{"git-midx-bitmap", ".git/objects/pack/multi-pack-index.bitmap", 10 << 20, 10 << 20, true},
		{"git-pack", ".git/objects/pack/pack-abc.pack", 10 << 20, 10 << 20, true},
		{"git-idx", ".git/objects/pack/pack-abc.idx", 10 << 20, 10 << 20, true},
		{"git-rev", ".git/objects/pack/pack-abc.rev", 10 << 20, 10 << 20, true},
		{"non-git-idx", "app/data.idx", 10 << 20, 10 << 20, false},
		{"gzip", "backups/archive.tar.gz", 10 << 20, 10 << 20, true},
		{"zip-upper", "dist/Bundle.ZIP", 10 << 20, 10 << 20, true},
		{"zstd", "cache/data.zst", 10 << 20, 10 << 20, true},
		{"mp4", "media/clip.mp4", 10 << 20, 10 << 20, true},
		{"plain-bin", "data/model.bin", 10 << 20, 10 << 20, false},
		{"source-file", "src/main.go", 10 << 20, 10 << 20, false},
		{"huge-growth", "data/model.bin", 16 << 20, 1 << 20, true},
		{"moderate-growth", "data/model.bin", 16 << 20, 8 << 20, false},
		{"small-growth", "data/small.bin", 2 << 20, 100 << 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local := scan.Entry{Path: tc.path, Kind: scan.KindFile, Size: tc.local}
			remote := &scan.Entry{Path: tc.path, Kind: scan.KindFile, Size: tc.remote}
			if got := skipDelta(local, remote); got != tc.want {
				t.Fatalf("skipDelta(%s, %d -> %d) = %v, want %v", tc.path, tc.remote, tc.local, got, tc.want)
			}
		})
	}
}

func TestShouldFallbackToRange(t *testing.T) {
	f := &fileTask{e: scan.Entry{Size: 12 << 20}}
	for _, tc := range []struct {
		name    string
		size    int64
		matched int64
		conns   int
		want    bool
	}{
		{"low-reuse-parallel", 12 << 20, 1 << 20, 4, true},
		{"zero-reuse-parallel", 12 << 20, 0, 2, true},
		{"single-conn", 12 << 20, 0, 1, false},
		{"enough-reuse", 12 << 20, 3 << 20, 4, false},
		{"size-changed", 10 << 20, 0, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldFallbackToRange(f, tc.size, tc.matched, tc.conns); got != tc.want {
				t.Fatalf("shouldFallbackToRange = %v, want %v", got, tc.want)
			}
		})
	}
	small := &fileTask{e: scan.Entry{Size: 2 << 20}}
	if shouldFallbackToRange(small, 2<<20, 0, 4) {
		t.Fatal("should not fall back below minSteal")
	}
}

func pseudoRandomBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	x := seed
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = byte(x)
	}
	return b
}

func TestLargeBinarySkipDeltaAndFallback(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	write := func(rel string, data []byte) {
		t.Helper()
		abs := filepath.Join(src, rel)
		if err := os.MkdirAll(filepath.Dir(abs), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abs, data, 0o640); err != nil {
			t.Fatal(err)
		}
	}

	midxPath := ".git/objects/pack/multi-pack-index"
	midx1 := pseudoRandomBytes(12<<20, 1)
	blob1 := pseudoRandomBytes(12<<20, 2)
	write(midxPath, midx1)
	write("blob.bin", blob1)

	var progress Progress
	opt := Options{
		Src:        src,
		Dst:        transport.Endpoint{Path: dst},
		Conns:      4,
		Compress:   0,
		Delete:     true,
		DeltaMin:   128 << 10,
		Rich:       true,
		OnProgress: func(p Progress) { progress = p },
		Log:        io.Discard,
	}
	run := func() *Summary {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		sum, err := Run(ctx, opt)
		if err != nil {
			t.Fatal(err)
		}
		if sum.ErrorCount != 0 {
			t.Fatalf("remote errors: %v", sum.Errors)
		}
		if progress.Phase != "Finishing" || progress.FilesDone != progress.FilesTotal ||
			progress.BytesDone != sum.Bytes || progress.BytesTotal != sum.Bytes || progress.Failed != 0 {
			t.Fatalf("incomplete progress: %+v, summary: %+v", progress, sum)
		}
		assertSameTree(t, src, dst)
		return sum
	}

	// Initial sync.
	run()

	// Touching multi-pack-index with identical content should hash-match (metaOnly, 0 literal).
	future := time.Now().Add(5 * time.Second)
	if err := os.Chtimes(filepath.Join(src, midxPath), future, future); err != nil {
		t.Fatal(err)
	}
	if sum := run(); sum.MetaOnly != 1 || sum.Transferred != 0 || sum.Literal != 0 {
		t.Fatalf("touched multi-pack-index: got %+v", sum)
	}

	// Rewriting multi-pack-index skips delta and uses parallel connections.
	midx2 := pseudoRandomBytes(13<<20, 3)
	write(midxPath, midx2)
	if sum := run(); sum.Conns < 2 || sum.Matched != 0 || sum.Literal != int64(len(midx2)) || sum.Transferred != 1 {
		t.Fatalf("rewritten multi-pack-index: got %+v", sum)
	}

	// Completely rewriting a non-blacklisted large binary file of the same size
	// enters delta, detects low reuse, and falls back to parallel range writes.
	blob2 := pseudoRandomBytes(12<<20, 4)
	write("blob.bin", blob2)
	if err := os.Chtimes(filepath.Join(src, "blob.bin"), future.Add(5*time.Second), future.Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	if sum := run(); sum.Conns < 2 || sum.Matched != 0 || sum.Literal != int64(len(blob2)) || sum.Transferred != 1 {
		t.Fatalf("low-reuse delta fallback: got %+v", sum)
	}

	// A small edit to blob.bin should still reuse most of the file via delta.
	fh, err := os.OpenFile(filepath.Join(src, "blob.bin"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteAt([]byte("small edit"), 6<<20); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	if sum := run(); sum.Matched < 10<<20 || sum.Literal > 1<<20 || sum.Transferred != 1 {
		t.Fatalf("high-reuse delta: got %+v", sum)
	}
}

// A remote host controls the manifest. Reject ambiguous paths and any child
// that would write through a symlink before creating destination entries.
func TestRemoteCopyManifest(t *testing.T) {
	root := scan.Entry{Kind: scan.KindDir}
	link := scan.Entry{Path: "link", Kind: scan.KindSymlink, Link: "../elsewhere"}
	for _, entries := range [][]scan.Entry{
		{root, {Kind: scan.KindFile, Path: "../escape"}},
		{root, {Kind: scan.KindFile, Path: "/absolute"}},
		{root, link, link},
		{root, link, {Kind: scan.KindFile, Path: "link/child"}},
		{root, {Kind: scan.KindFile, Path: "missing/child"}},
		{root, {Kind: scan.KindFile, Path: "negative", Size: -1}},
	} {
		if err := validateSource(entries, true); err == nil {
			t.Errorf("accepted unsafe entries: %+v", entries)
		}
	}
}
