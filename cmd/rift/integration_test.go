package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSyncPipelines(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "rift")
	build := exec.Command("go", "build", "-race", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	for _, tc := range []struct {
		direct          bool
		conns, compress int
	}{
		{false, 1, 0}, {false, 4, 1}, {true, 1, 1}, {true, 4, 0},
	} {
		t.Run(fmt.Sprintf("direct=%v/conns=%d/zstd=%d", tc.direct, tc.conns, tc.compress), func(t *testing.T) {
			src, dst := t.TempDir(), t.TempDir()
			if err := os.Mkdir(filepath.Join(src, "sub"), 0755); err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(1, 2))
			data := make([]byte, 384<<10)
			for i := range data {
				data[i] = byte(rng.Uint32())
			}
			write := func(name string, data []byte) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(src, name), data, 0640); err != nil {
					t.Fatal(err)
				}
			}
			// Cross both the read-ahead byte budget and empty-file slot bound.
			for i := range 180 {
				write(fmt.Sprintf("sub/f%04d", i), data)
			}
			for i := range 1100 {
				write(fmt.Sprintf("empty%04d", i), nil)
			}
			large := bytes.Repeat(data, 32)
			write("large", large)
			write("deleted", []byte("gone later"))
			write("conflict", []byte("file becomes directory"))
			if err := os.Symlink("sub/f0000", filepath.Join(src, "link")); err != nil {
				t.Fatal(err)
			}
			run := func(extra ...string) string {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
				defer cancel()
				args := []string{"--conns=" + strconv.Itoa(tc.conns), "--compress-level=" + strconv.Itoa(tc.compress), "--delete"}
				if tc.direct {
					args = append(args, "--direct")
				}
				args = append(args, extra...)
				args = append(args, src+"/", dst)
				cmd := exec.CommandContext(ctx, bin, args...)
				cmd.Env = append(os.Environ(), "RIFT_DEBUG=1")
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("sync: %v\n%s", err, out)
				}
				if tc.direct && !strings.Contains(string(out), "direct TCP connected") {
					t.Fatalf("direct silently fell back:\n%s", out)
				}
				return string(out)
			}
			run()
			compareTrees(t, src, dst)
			if out := run(); !strings.Contains(out, "synced 0 files") {
				t.Fatalf("no-op transferred data:\n%s", out)
			}
			// Metadata-only, deltas, recursive replacement, symlinks and deletes.
			stamp := time.Unix(1700000000, 123456000)
			if err := os.Chtimes(filepath.Join(src, "sub/f0001"), stamp, stamp); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(filepath.Join(src, "sub/f0002"), 0600); err != nil {
				t.Fatal(err)
			}
			write("sub/f0003", []byte("small replacement"))
			large[2<<20] ^= 1
			write("large", large)
			if err := os.Remove(filepath.Join(src, "deleted")); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(filepath.Join(src, "conflict")); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(src, "conflict"), 0755); err != nil {
				t.Fatal(err)
			}
			write("conflict/child", []byte("child"))
			if err := os.Remove(filepath.Join(src, "link")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("large", filepath.Join(src, "link")); err != nil {
				t.Fatal(err)
			}
			run()
			compareTrees(t, src, dst)
		})
	}
}

func compareTrees(t *testing.T, src, dst string) {
	t.Helper()
	count := 0
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		a, err := os.Lstat(path)
		if err != nil {
			return err
		}
		b, err := os.Lstat(filepath.Join(dst, rel))
		if err != nil {
			return err
		}
		if a.Mode().Type() != b.Mode().Type() || (a.Mode()&os.ModeSymlink == 0 && a.Mode() != b.Mode()) {
			return fmt.Errorf("%s mode: %v != %v", rel, a.Mode(), b.Mode())
		}
		if !a.ModTime().Equal(b.ModTime()) {
			return fmt.Errorf("%s mtime: %v != %v", rel, a.ModTime(), b.ModTime())
		}
		if a.Mode().IsRegular() {
			hash := func(name string) ([32]byte, error) {
				var sum [32]byte
				f, err := os.Open(name)
				if err != nil {
					return sum, err
				}
				defer func() { _ = f.Close() }()
				h := sha256.New()
				if _, err := io.Copy(h, f); err != nil {
					return sum, err
				}
				copy(sum[:], h.Sum(nil))
				return sum, nil
			}
			x, err := hash(path)
			if err != nil {
				return err
			}
			y, err := hash(filepath.Join(dst, rel))
			if err != nil {
				return err
			}
			if x != y {
				return fmt.Errorf("%s contents differ", rel)
			}
		} else if a.Mode()&os.ModeSymlink != 0 {
			x, err := os.Readlink(path)
			if err != nil {
				return err
			}
			y, err := os.Readlink(filepath.Join(dst, rel))
			if err != nil {
				return err
			}
			if x != y {
				return fmt.Errorf("%s link differs", rel)
			}
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	if err := filepath.WalkDir(dst, func(_ string, _ os.DirEntry, err error) error { got++; return err }); err != nil {
		t.Fatal(err)
	}
	if got != count {
		t.Fatalf("extra receiver entries: %d != %d", got, count)
	}
}

// TestCopyRoutes exercises path resolution, truncated or misdirected writes,
// and independent transport negotiation on both sides of a relay.
func TestCopyRoutes(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "rift")
	if out, err := exec.Command("go", "build", "-race", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	// Each host runs its own server. The blocked alias cannot resolve a direct
	// address, so its original process must also handle the file data.
	ssh := filepath.Join(dir, "ssh")
	if err := os.WriteFile(ssh, []byte(`#!/bin/sh
if [ "$1" = -G ]; then
  case "$*" in *blocked*) exit 1;; esac
  echo hostname 127.0.0.1
  exit
fi
exec "$RIFT_BIN" serve
`), 0700); err != nil {
		t.Fatal(err)
	}
	run := func(success bool, args ...string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, append([]string{"cp", "-e", ssh}, args...)...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "RIFT_DEBUG=1", "RIFT_BIN="+bin, "GORACE=atexit_sleep_ms=0")
		out, err := cmd.CombinedOutput()
		if (err == nil) != success || ctx.Err() != nil || bytes.Contains(out, []byte("WARNING: DATA RACE")) {
			t.Fatalf("cp %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0640); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"tree", "out", "outside"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0750); err != nil {
			t.Fatal(err)
		}
	}
	big := bytes.Repeat([]byte("large range test"), 600001)
	write("tree/big", big)
	write("tree/small", []byte("new"))
	write("extra", []byte("two"))
	if err := os.Symlink("small", filepath.Join(dir, "tree/link")); err != nil {
		t.Fatal(err)
	}
	out := run(true, "-3rpC", "left:tree", "right:renamed")
	if strings.Count(out, "direct TCP connected (TLS 1.3)") != 2 {
		t.Fatal(out)
	}
	compareTrees(t, filepath.Join(dir, "tree"), filepath.Join(dir, "renamed"))
	out = run(true, "left:tree/big", "blocked:out")
	if !strings.Contains(out, "using SSH") || strings.Count(out, "direct TCP connected") != 1 {
		t.Fatal(out)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "out/big")); err != nil || !bytes.Equal(got, big) {
		t.Fatal("relay corrupted file", err)
	}
	write("existing", []byte("old"))
	if err := os.Link(filepath.Join(dir, "existing"), filepath.Join(dir, "retained")); err != nil {
		t.Fatal(err)
	}
	run(true, "--ssh", "left:tree/small", "existing")
	run(true, "tree/small", "extra", "out")
	for name, want := range map[string]string{"existing": "new", "retained": "old", "out/small": "new", "out/extra": "two"} {
		if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(got) != want {
			t.Errorf("%s: %q, %v", name, got, err)
		}
	}
	run(true, "-n", "tree/small", "dry")
	run(false, "tree", "out")
	run(false, "-r", "tree", "tree/sub")
	run(false, "--delete", "extra", "out")
	run(false, "left:missing", "right:dry")
	run(false, "tree/small", "extra", "dry")
	if _, err := os.Stat(filepath.Join(dir, "dry")); !os.IsNotExist(err) {
		t.Fatal("unexpected write", err)
	}
	if err := os.Symlink("../outside", filepath.Join(dir, "out/tree")); err != nil {
		t.Fatal(err)
	}
	run(false, "-r", "left:tree", "out")
	if files, err := os.ReadDir(filepath.Join(dir, "outside")); err != nil || len(files) != 0 {
		t.Fatal("followed destination symlink", err)
	}
}
