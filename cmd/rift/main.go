// Command rift synchronizes local directories and copies files between
// local and remote paths using SSH and optional TLS data connections.
package main

import (
	"context"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"runtime/pprof"
	"strings"
	"time"

	"github.com/shxntanu/rift/internal/client"
	"github.com/shxntanu/rift/internal/process"
	"github.com/shxntanu/rift/internal/proto"
	"github.com/shxntanu/rift/internal/scan"
	"github.com/shxntanu/rift/internal/server"
	"github.com/shxntanu/rift/internal/transport"
	"github.com/zeebo/xxh3"
	"golang.org/x/sys/unix"
)

// Set via -ldflags at build time.
var (
	version = "dev"
	buildID string
)

const copyUsage = `Usage: rift cp [OPTIONS] SRC... [USER@HOST:]DEST

Copy files or trees between local and remote paths.
Use one remote source or one or more local sources.
Multiple sources require an existing directory.

  -3                    route remote-to-remote copies through this machine (default)
  -r, --recursive       copy directories, preserving symlinks
  -p, --preserve        preserve modification times and ordinary permissions
  -C, --compress        compress data with zstd
  -j, --conns=N         maximum parallel connections (1-32)
  -e, --rsh=CMD         SSH command for login and deployment
      --ssh             carry data over SSH instead of direct TLS 1.3
      --direct          request TLS 1.3 (default for remote copies)
  -n, --dry-run         list planned copies
  -v, --verbose         list transferred files
  -q, --quiet           hide progress and summary
`

const usage = `rift - fast parallel directory sync over SSH, rsync compatible

Usage:
  rift [OPTIONS] SRC [USER@]HOST:DEST
  rift [OPTIONS] SRC DEST
  rift cp [OPTIONS] SRC... [USER@HOST:]DEST  (see rift cp --help)
  rift watch [OPTIONS] SRC [USER@]HOST:DEST
  rift cleanup [-n|--dry-run] [-q|--quiet]

Like rsync, "SRC/" copies the contents of SRC into DEST while "SRC" copies
the directory itself to DEST/SRC. The remote side installs itself into
~/.rift/bin on first use; only ssh access is needed.

rsync options:
  -a, -r, -l, -p, -t, -g, -o, -D   accepted (rift always syncs recursively
                                   with links, permissions and times)
  -v, --verbose            list transferred files (-i/--itemize-changes too)
  -q, --quiet              no progress or summary
  -n, --dry-run            show what would change
  -c, --checksum           compare by content instead of size+mtime
  -I, --ignore-times       same as --checksum
  -z, --compress           zstd compression (on by default in rift)
      --compress-level=N   zstd level 1-4, 0 disables
      --no-compress        disable compression
      --delete             delete receiver files missing on the sender
                           (--del/--delete-before/-during/-after/-delay)
  -f, --filter=RULE        rsync filter rule: "- PAT", "+ PAT", "P PAT",
                           "R PAT", "H PAT", "S PAT", ":- .gitignore", ...
      --exclude=PAT        same as --filter='- PAT'
      --include=PAT        same as --filter='+ PAT'
      --exclude-from=FILE  read exclude patterns from FILE
      --include-from=FILE  read include patterns from FILE
  -F                       same as --filter=': .rsync-filter'
  -e, --rsh=CMD            ssh command, e.g. "ssh -p 2222"
  -u, --update             skip files that are newer on the receiver
      --ignore-existing    skip files that exist on the receiver
      --size-only          skip files whose size matches
      --modify-window=N    treat mtimes within N seconds as equal
  -W, --whole-file         disable delta transfer
  -P, --progress, --partial, --stats, -h   accepted

rift options:
      --rich               live overall and per-file progress on a terminal
  -j, --conns=N            maximum connections (auto-sized, default 32)
      --direct             experimental TLS 1.3 over TCP with SSH fallback
      --gitignore          send exactly what git sees (git ls-files); never
                           deletes ignored files or .git on the receiver
      --delta-min=SIZE     delta-transfer changed files at least SIZE (128K)
      --no-fast-cipher     don't prefer AES-GCM for ssh
      --persist            keep the agent and server sessions for reuse
                           (agent exits after 15 idle minutes)
      --no-persist         close sessions after each sync (default)
`

func main() {
	// RIFT_PROFILE=dir writes CPU profiles for the client and any local
	// server processes into dir.
	if dir := os.Getenv("RIFT_PROFILE"); dir != "" {
		role := "client"
		if len(os.Args) > 1 && os.Args[1] == "serve" {
			role = "server"
		}
		if f, err := os.Create(fmt.Sprintf("%s/%s-%d.pprof", dir, role, os.Getpid())); err == nil {
			_ = pprof.StartCPUProfile(f)
			defer pprof.StopCPUProfile()
		}
	}
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		debug.SetGCPercent(400)
		ctx, stop := process.NotifyContext(context.Background())
		defer stop()
		if err := server.ServeContext(ctx, stdio{}); err != nil && ctx.Err() == nil {
			fmt.Fprintln(os.Stderr, "rift serve:", err)
			pprof.StopCPUProfile()
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "__agent" {
		ctx, stop := process.NotifyContext(context.Background())
		defer stop()
		if err := serveAgent(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "rift agent:", err)
			os.Exit(1)
		}
		return
	}
	code := run(os.Args[1:])
	pprof.StopCPUProfile()
	os.Exit(code)
}

// logo.ans is generated by assets/gen.go.
//
//go:embed logo.ans
var logo string

// printLogo shows the logo only where it will render: a truecolor terminal
// without NO_COLOR.
func printLogo(out *os.File) {
	if os.Getenv("NO_COLOR") != "" {
		return
	}
	if ct := os.Getenv("COLORTERM"); ct != "truecolor" && ct != "24bit" {
		return
	}
	if fi, err := out.Stat(); err != nil || fi.Mode()&os.ModeCharDevice == 0 {
		return
	}
	fmt.Fprint(out, "\n", logo, "\n")
}

type stdio struct{}

func (stdio) Read(p []byte) (int, error)  { return os.Stdin.Read(p) }
func (stdio) Write(p []byte) (int, error) { return os.Stdout.Write(p) }
func (stdio) Close() error                { return errors.Join(os.Stdin.Close(), os.Stdout.Close()) }

func run(args []string) int {
	watch := len(args) > 0 && args[0] == "watch"
	cleanup := len(args) > 0 && args[0] == "cleanup"
	cp := len(args) > 0 && args[0] == "cp"
	if watch || cleanup || cp {
		args = args[1:]
	}
	cfg, err := parseMode(args, cp)
	help := usage
	if cp {
		help = copyUsage
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "rift:", err)
		fmt.Fprintln(os.Stderr, "rift: see rift --help")
		return 1
	}
	if cfg.help {
		printLogo(os.Stdout)
		fmt.Print(help)
		return 0
	}
	if cfg.version {
		printLogo(os.Stdout)
		fmt.Printf("rift %s (protocol %d, build %s)\n", version, proto.Version, getBuildID())
		return 0
	}
	if cleanup {
		return runCleanup(cfg)
	}
	if len(cfg.pos) < 2 || (!cp && len(cfg.pos) != 2) {
		if len(cfg.pos) > 2 {
			fmt.Fprintln(os.Stderr, "rift: multiple sources are not supported yet")
		} else {
			fmt.Fprint(os.Stderr, help)
		}
		return 1
	}
	src := cfg.pos[0]
	if !cp {
		if fi, err := os.Stat(src); err != nil {
			fmt.Fprintln(os.Stderr, "rift:", err)
			return 1
		} else if !fi.IsDir() {
			fmt.Fprintf(os.Stderr, "rift: %s: only directory sources are supported yet\n", src)
			return 1
		}
		if strings.Contains(src, ":") && transport.ParseEndpoint(src).Host != "" {
			fmt.Fprintln(os.Stderr, "rift: pulling from a remote source is not supported yet")
			return 1
		}
	}
	dst := transport.ParseEndpoint(cfg.pos[len(cfg.pos)-1])
	if strings.HasPrefix(dst.Host, "-") {
		fmt.Fprintln(os.Stderr, "rift: invalid destination host")
		return 1
	}
	if strings.HasPrefix(dst.Path, ":") {
		fmt.Fprintln(os.Stderr, "rift: rsync daemon (host::module) destinations are not supported")
		return 1
	}
	if !cp {
		dst.Path = destRoot(src, dst.Path)
	}
	if dst.Path == "" {
		dst.Path = "."
	}

	src, err = filepath.Abs(src)
	if err != nil {
		fmt.Fprintln(os.Stderr, "rift:", err)
		return 1
	}
	if dst.Host == "" && !cp {
		dst.Path, err = filepath.Abs(dst.Path)
		if err != nil {
			fmt.Fprintln(os.Stderr, "rift:", err)
			return 1
		}
	}
	sshFields := strings.Fields(cfg.ssh)
	if len(sshFields) == 0 {
		sshFields = []string{"ssh"}
	}
	_, ttyErr := unix.IoctlGetWinsize(int(os.Stderr.Fd()), unix.TIOCGWINSZ)
	isTTY := ttyErr == nil && os.Getenv("TERM") != "dumb"
	debug.SetGCPercent(400)

	opt := client.Options{
		Src:            src,
		Dst:            dst,
		Conns:          cfg.conns,
		Compress:       cfg.compress,
		Delete:         cfg.del,
		Checksum:       cfg.checksum,
		DryRun:         cfg.dryRun,
		Rules:          cfg.rules,
		GitIgnore:      cfg.gitignore,
		DeltaMin:       cfg.deltaMin,
		SizeOnly:       cfg.sizeOnly,
		Update:         cfg.update,
		IgnoreExisting: cfg.ignoreExisting,
		ModifyWindow:   cfg.modifyWindow,
		Verbose:        cfg.verbose > 0 || cfg.dryRun,
		Progress:       isTTY && !cfg.quiet,
		Rich:           cfg.rich && isTTY && !cfg.quiet && !cfg.dryRun,
		Transport: transport.Options{
			Direct:     cfg.direct,
			SSH:        sshFields[0],
			SSHArgs:    sshFields[1:],
			FastCipher: !cfg.noFastCipher,
			BuildID:    getBuildID(),
			Persist:    cfg.persist,
			PersistFor: "15m",
		},
		Log: os.Stderr,
	}

	if cp {
		opt.Copy = &client.CopyOptions{Sources: cfg.pos[:len(cfg.pos)-1], Recursive: cfg.recursive, Preserve: cfg.preserve}
	}
	ctx, stop := process.NotifyContext(context.Background())
	defer stop()
	if opt.Rich {
		printLogo(os.Stderr)
	}
	syncOnce := func() int {
		sum, err := func() (*client.Summary, error) {
			syncOpt := opt
			if opt.Rich {
				display := newRichProgress(os.Stderr)
				defer func() {
					if err := display.Close(); err != nil {
						fmt.Fprintln(os.Stderr, "rift: progress display:", err)
					}
				}()
				syncOpt.Log = display
				syncOpt.OnProgress = display.Update
				display.Update(client.Progress{Phase: "Starting sync"})
			}
			if !cfg.persist {
				return client.Run(ctx, syncOpt)
			}
			return runAgentClient(ctx, syncOpt)
		}()
		if err != nil {
			fmt.Fprintln(os.Stderr, "rift:", err)
			return 1
		}
		for _, e := range sum.Errors {
			fmt.Fprintln(os.Stderr, "rift: error:", e)
		}
		if sum.ErrorCount > len(sum.Errors) {
			fmt.Fprintf(os.Stderr, "rift: ... and %d more errors\n", sum.ErrorCount-len(sum.Errors))
		}
		if !cfg.quiet {
			printSummary(sum, cfg.dryRun, cp)
		}
		if sum.ErrorCount > 0 {
			return 23
		}
		return 0
	}
	if !watch {
		return syncOnce()
	}
	cache := scan.NewCache(src)
	defer cache.Close()
	filter, _ := scan.NewFilter(nil)
	baseline, err := cache.Scan(ctx, filter)
	if err != nil {
		fmt.Fprintln(os.Stderr, "rift watch:", err)
		return 1
	}
	snapshot := func(r *scan.Result) map[string]scan.Entry {
		m := make(map[string]scan.Entry, len(r.Entries))
		for _, e := range r.Entries {
			m[e.Path] = e
		}
		return m
	}
	previous := snapshot(baseline)
	code := syncOnce()
	if code != 0 {
		return code
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return 0
		case <-ticker.C:
			if !cache.Changed() {
				continue
			}
			result, err := cache.Scan(ctx, filter)
			if err != nil {
				fmt.Fprintln(os.Stderr, "rift watch:", err)
				return 1
			}
			next := snapshot(result)
			if !cfg.checksum && maps.Equal(previous, next) {
				continue
			}
			previous = next
			if code := syncOnce(); code != 0 && ctx.Err() == nil {
				fmt.Fprintln(os.Stderr, "rift watch: sync failed; waiting for the next change")
			}
		}
	}
}

func printSummary(s *client.Summary, dryRun, cp bool) {
	if cp {
		verb := "copied"
		if dryRun {
			verb = "would copy"
		}
		fmt.Fprintf(os.Stderr, "rift: %s %d files (%s) in %s using %d connections\n", verb, s.Transferred, client.HumanBytes(s.Bytes), s.Elapsed.Round(time.Millisecond), s.Conns)
		return
	}
	verb := "synced"
	if dryRun {
		verb = "would sync"
	}
	fmt.Fprintf(os.Stderr, "rift: %s %d files (%s), %d metadata-only, %d deleted | scanned %d local / %d remote in %s\n",
		verb, s.Transferred, client.HumanBytes(s.Bytes), s.MetaOnly, s.Deleted,
		s.Scanned, s.RemoteScanned, s.ScanTime.Round(1e6))
	if dryRun {
		return
	}
	secs := s.Elapsed.Seconds()
	ratio := ""
	if s.WireOut > 0 && s.Literal >= 64<<10 {
		ratio = fmt.Sprintf(", %.1fx vs raw", float64(s.Literal+s.Matched)/float64(s.WireOut))
	}
	fmt.Fprintf(os.Stderr, "rift: wire %s out / %s in%s | delta reused %s | %d conns, %d steals | %.2fs (%s/s)\n",
		client.HumanBytes(s.WireOut), client.HumanBytes(s.WireIn), ratio,
		client.HumanBytes(s.Matched), s.Conns, s.Steals, secs,
		client.HumanBytes(int64(float64(s.Bytes)/max(secs, 1e-3))))
}

// getBuildID names the remote server binary. Release builds inject it;
// otherwise it is derived from this executable's contents so any rebuild
// deploys a fresh, matching server.
func getBuildID() string {
	if buildID != "" {
		return buildID
	}
	self, err := os.Executable()
	if err != nil {
		return version
	}
	f, err := os.Open(self)
	if err != nil {
		return version
	}
	defer f.Close()
	h := xxh3.New()
	if _, err := io.Copy(h, f); err != nil {
		return version
	}
	return hex.EncodeToString(h.Sum(nil))
}
