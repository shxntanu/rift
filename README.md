<p align="center">
  <img src="assets/icon.svg" alt="rift logo" width="160">
</p>

<h1 align="center">rift</h1>

<p align="center">
  <a href="https://github.com/shxntanu/rift/stargazers"><img src="https://img.shields.io/github/stars/shxntanu/rift" alt="GitHub stars"></a>
  <a href="https://github.com/shxntanu/rift/blob/main/LICENSE"><img src="https://img.shields.io/github/license/shxntanu/rift" alt="MIT license"></a>
  <img src="https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white" alt="Go 1.27+">
</p>

Rift copies files and syncs directories over parallel connections. Use
[`rift cp`](#copy-files-with-rift-cp) for a one-time transfer or `rift` to
sync a directory and reuse data already on the destination.

```sh
# Copy a file between two servers through this machine
rift cp build:/artifacts/app.tar deploy:/releases/

# Sync a local project and remove stale files from the destination
rift -av --delete ./ me@server:/code/project
```

If you already have an rsync command, swap the binary name:

```sh
rift -rav --delete \
    --filter='P /build/***' \
    --filter=':- .gitignore' \
    ./ me@server:/code/project
```

Nothing needs to be installed on the server. The first time rift connects to
a host, it copies a small static server binary into `~/.rift/bin` over the
same SSH connection. The remote only needs `sh` and `gzip`.

## Quickstart

On Linux or macOS (Intel/AMD and ARM64), install the latest release without Go:

```sh
curl -fsSL https://github.com/shxntanu/rift/releases/latest/download/install.sh | sh
```

## Copy files with `rift cp`

```sh
# Upload one file or several files
rift cp archive.tar me@server:/backups/
rift cp *.log me@server:/logs/

# Download a file and give it a new name
rift cp me@server:/backups/archive.tar ./restored.tar

# Copy a directory, keeping permissions and modification times
rift cp -rp ./project me@server:/work/

# Copy between local paths
rift cp archive.tar ./backup.tar
```

### Route a copy through this machine

```sh
rift cp -3 build:/artifacts/app.tar deploy:/releases/app.tar
```

Rift connects to both hosts from the machine running the command. The `-3`
flag is optional. The route is the same without it.

```text
build  ──▶  this machine  ──▶  deploy
```

You need SSH access to both hosts. They never need to connect to each other
or share credentials. Rift forwards chunks through memory without saving a
local copy. This machine can read the data and uses bandwidth on both legs.

### Choose the destination

Use one named remote source or one or more local sources. Multiple sources
need distinct basenames and an existing destination directory. For a single
source, an existing directory receives the source basename. Otherwise the
destination names the new file or tree. A destination ending in `/` must exist.
Use `-r` for a directory. A trailing slash on the source still copies the
directory itself. Rift preserves symlinks as links.

Copy skips the destination tree scan and always sends the full contents.
It replaces each file by rename after writing it and leaves unrelated files
alone. An interrupted tree copy can leave some files updated. Use the default
sync command for repeated directory updates that can reuse existing data.

### Copy options

- `-p` preserves modification times and ordinary permission bits. By default,
  Rift uses the copy time and strips group and other write access.
- `-C` enables zstd compression. It is off by default for copies.
- `-j N` limits parallel connections per endpoint. `-n` previews the copy.
- `-e "ssh -p 2222"` sets the SSH command for both endpoints. Use SSH host
  aliases if the two servers need different ports or keys.
- `--ssh` keeps all data on SSH. By default, each remote connection tries
  [TLS 1.3 over TCP](#direct-tcp-experimental) after SSH login and falls back
  independently when direct setup fails.

Run `rift cp --help` for all copy options or
[benchmark a copy](#benchmark-a-copy) on your own network.

## Wasn't rsync good enough?

Yes, sure. `rsync` is just good enough and it works. But when I had to sync a local git repo to my
server (which I hadn't done in a while), all the `.git` files started becoming a bottleneck. It would
take upwards of 10 minutes for me to simply sync all the `pack` and `idx` files, at which point
I would just stop it and think of resuming this activity it some other day.

## Benchmarks

The directory sync benchmark below used a warm page cache and `--persist`
to reuse SSH connections. It compares Rift sync with rsync. For a comparison
with `scp`, [benchmark a copy](#benchmark-a-copy).

| Scenario   |   rsync |    rift |      |
| ---------- | ------: | ------: | ---: |
| Fresh copy | 626.41s | 108.00s | 5.8x |

The rsync here is the one that ships with macOS (openrsync). A localhost
benchmark also hides network latency, which is exactly where rift's design
pays off most. Don't take these numbers on faith; run
[`rift-bench`](#benchmark-it-yourself) against your own machine and your own
repository.

## How it works

| Optimization                | What it does                                                                                                                                                 |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Automatic deployment        | Starts the same binary on the remote over SSH; installs a matching server when needed.                                                                       |
| Persistent agent            | Opt in with `--persist` to reuse server processes, compression streams and watched scans; exits after 15 idle minutes.                                       |
| Safe session reuse          | Queues simultaneous syncs, resets connections when destinations change, and starts a matching agent after rebuilds.                                          |
| Watch mode                  | `rift watch --delete ./ me@server:/code/project` syncs after saves, checking every 100 ms.                                                                   |
| Incremental scans           | Uses inotify on Linux and FSEvents on macOS to re-scan changed directories; falls back to full walks when needed.                                            |
| Parallel directory walks    | Scans directories concurrently and uses `fstatat` relative to open directory descriptors to avoid repeated path resolution.                                  |
| Overlapped setup            | Scans locally while SSH connects, pipelines the remote scan behind hello, and warms worker connections during the remote scan.                               |
| Pruned scans                | Skips protected remote-only trees; `--gitignore` uses git to determine file membership.                                                                      |
| Metadata fast path          | Compares size and mtime first; hashes candidates in parallel with XXH3-128 to avoid sending unchanged contents.                                              |
| Content-defined deltas      | FastCDC finds reusable chunks in changed files from 128 KiB; sends copy instructions and only the new bytes.                                                 |
| Delta verification          | Checks the reconstructed file against the source hash; resends in full if verification fails.                                                                |
| Adaptive connection count   | Uses planned work, hello RTT and the SSH window to size the pool: up to 8 on low-latency links, 32 otherwise.                                                |
| SSH window detection        | Reads advertised windows when available; otherwise assumes 2 MiB, or skips fixed-window sizing for identified HPN builds.                                    |
| Independent SSH connections | Gives each connection its own TCP window and encryption process; prefers hardware-accelerated AES-GCM.                                                       |
| Warm SSH fallback           | With `--persist`, keeps separate ControlMaster sockets for 15 minutes so restarting a server can skip SSH handshakes.                                        |
| Small-file read-ahead       | 24 readers feed connection workers independently, bounded by 64 MiB and 1,024 files.                                                                         |
| Batched small files         | Sends files up to 1 MiB with their metadata in one message; creates new files with final permissions.                                                        |
| Parallel large files        | Schedules largest files first and writes 1 MiB chunks into shared temporary files across connections.                                                        |
| Work stealing               | Idle connections take the back half of unfinished ranges to shorten the transfer tail.                                                                       |
| Double-buffered reads       | Overlaps large-file disk reads with compression and network writes.                                                                                          |
| Parallel server applies     | 16 lanes per connection apply independent paths concurrently, preserve same-path order, and bound queued payloads to 64 MiB.                                 |
| Ordering fences             | Drains applies before namespace changes, reads, directory metadata and sync acknowledgements; keeps delta sequences sequential.                              |
| Batched compression         | Packs binary frames into zstd streams and flushes batches, turning many small messages into fewer writes.                                                    |
| Fewer round trips           | Avoids redundant barriers and server-exit waits; warm no-ops need one scan round trip, simple size-changing edits usually two.                               |
| Ordered finishing           | Confirms file writes before deleting children then parents and restoring directory mtimes last.                                                              |
| Optional direct TCP         | Experimental `--direct` uses SSH-authenticated TLS 1.3 streams to bypass SSH data overhead, with SSH fallback. [Security notes](docs/direct-security.md). |

## Install

On Linux or macOS (Intel/AMD and ARM64), install the latest release without Go:

```sh
curl -fsSL https://github.com/shxntanu/rift/releases/latest/download/install.sh | sh
```

The installer verifies the bundle's SHA-256 checksum and installs `rift` and its
four server binaries into `~/.local/bin`. Add that directory to your `PATH` if
needed. Run the same command to upgrade. It requires `curl`, `tar`, and
`sha256sum` (Linux) or `shasum` (macOS), and does not need sudo.

To pin a version or choose another directory:

```sh
curl -fsSL https://github.com/shxntanu/rift/releases/latest/download/install.sh \
  | RIFT_INSTALL_DIR="$HOME/bin" sh -s -- v0.1.0
rift --version
```

You can also download the bundle and `checksums.txt` from
[GitHub Releases](https://github.com/shxntanu/rift/releases). Each bundle contains
all four platforms so a client can deploy a matching server to a different
platform without needing Go. Keep the `rift-<os>-<arch>` files beside `rift`.

### Build from source

You need Go 1.27 or newer to build.

```sh
git clone https://github.com/shxntanu/rift
cd rift
make install            # into ~/.local/bin, or: make install PREFIX=/usr/local
```

`make` builds `bin/rift` together with server binaries for linux/amd64,
linux/arm64, darwin/amd64 and darwin/arm64. Keep those `rift-<os>-<arch>`
files next to `rift`, because they are what gets uploaded to a remote. For
any other platform, rift cross-compiles a server from the source tree when Go
is available.

## Use as a Go library

Import `github.com/shxntanu/rift` to sync directories directly from Go. Local
transfers run entirely in-process; remote pushes use OpenSSH. The library
requires Go 1.27.2 or newer and supports Linux and macOS.

The library and binary share release tags. After publishing `v0.3.0`, install
the library with:

```sh
go get github.com/shxntanu/rift@v0.3.0
```

### Sync a local directory

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/shxntanu/rift"
)

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
    defer cancel()

    summary, err := rift.Sync(ctx, "./src/", rift.Endpoint{Path: "./backup"}, rift.Options{})
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Transferred %d files (%d bytes)\n", summary.Transferred, summary.Bytes)
}
```

`src/` copies the directory's contents into `backup`; `src` copies the directory
itself into `backup/src`. Sources must be local directories. The destination
must not overlap the source.

Zero-value options enable compression, deltas, and automatic connection sizing.
Extra destination files are preserved unless you set `Delete: true`. Symlinks,
permissions, and modification times are preserved; ownership, hard links, ACLs,
and extended attributes are not synced.

### Reuse sessions between syncs

For repeated syncs, keep a `Runner` to reuse connections and watched scans:

```go
func syncDirectories(ctx context.Context, sources []string, dst rift.Endpoint) error {
    runner := rift.NewRunner(ctx)
    defer runner.Close()

    for _, src := range sources {
        if _, err := runner.Sync(ctx, src, dst, rift.Options{}); err != nil {
            return err
        }
    }
    return nil
}
```

Call `Sync` again on the same runner after source changes. Calls on one runner
are serialized; separate runners do not coordinate writes to overlapping
destinations. `Close` cancels active work and releases connections and watches.
This runs inside your application and does not start the CLI's persistent agent.

### Push over SSH

Set `Endpoint.Host` and supply receiver binaries for the remote platforms you
use. Extract them from the release bundle matching your library version, or
build them from the same Rift revision. Map keys describe the **remote** OS and
architecture, even when your application runs on another platform.

```go
func push(ctx context.Context) error {
    _, err := rift.Sync(ctx, "./src/", rift.Endpoint{
        Host: "me@server",
        Path: "/code/project",
    }, rift.Options{
        SSH: rift.SSHOptions{
            Args: []string{"-p", "2222"}, // Optional OpenSSH arguments.
            ServerBinaries: map[string]string{
                "linux/amd64": "./receivers/rift-linux-amd64",
                "linux/arm64": "./receivers/rift-linux-arm64",
            },
        },
    })
    return err
}
```

OpenSSH uses your normal SSH configuration and agent, including host aliases
and jump hosts. Authentication is noninteractive, so credentials and host-key
trust must already be configured. The remote needs `sh` and `gzip`; Rift
uploads the supplied receiver into `~/.rift/bin` when needed. The library does
not download or build receiver binaries and cannot talk to an rsync receiver.

### Options, progress, and errors

Set these fields on `rift.Options` as needed:

- `Rules: []string{"- *.tmp", "P /build/***"}` filters transfers and protects
  destination paths, using the same ordered rules as the CLI.
- `DryRun: true` returns planned counts without changing the destination tree.
  A remote dry run can still install its receiver into `~/.rift/bin`.
- `Checksum: true` compares content even when size and mtime match.
- `Conns: 8` caps connections; zero defaults to an automatically sized pool
  with a maximum of 32.
- `CompressionLevel: -1` disables compression; zero uses level 1, and levels
  1–4 are supported. `WholeFile: true` disables delta transfers.
- `GitIgnore: true` selects files through `git`, which requires a Git repository
  and invokes the `git` executable even for local transfers.
- `Log: os.Stderr` enables diagnostics; output is discarded by default.
- `OnProgress: func(p rift.Progress) { /* update your display */ }` receives
  structured snapshots without a terminal UI. Callbacks run serially within a
  sync and must return promptly. Do not call `Sync` or `Close` on the same
  runner synchronously from its callback.

Use a context deadline or cancellation to stop a sync. Check cancellation with
`errors.Is(err, context.Canceled)` or `errors.Is(err, context.DeadlineExceeded)`.
Applied changes are not rolled back when a sync fails or is canceled.

Individual operation failures return both a summary and a `*rift.PartialError`.
Use `errors.As` to inspect the count and up to 50 diagnostic messages:

```go
func syncWithErrors(ctx context.Context, src string, dst rift.Endpoint) error {
    summary, err := rift.Sync(ctx, src, dst, rift.Options{})
    var partial *rift.PartialError
    if errors.As(err, &partial) {
        log.Printf("%d operations failed; %d files reported transferred",
            partial.Count, summary.Transferred)
        for _, message := range partial.Errors {
            log.Print(message)
        }
    }
    return err
}
```

The helper examples use the `context`, `errors`, and `log` packages as applicable.
See [rift.go](rift.go) for all options and API contracts, and
[example_test.go](example_test.go) for a runnable local sync example.

## CLI Usage

```sh
rift cp [OPTIONS] SRC... DEST
```

[Copy mode](#copy-files-with-rift-cp) accepts local paths and remote paths
in the form `[USER@]HOST:PATH` on either side.

### Directory sync

```
rift [OPTIONS] SRC [USER@]HOST:DEST
rift [OPTIONS] SRC DEST
```

The trailing slash works as in rsync: `src/` copies the contents of `src`
into `DEST`, while `src` copies the directory itself to `DEST/src`.

rift always syncs recursively and preserves symlinks, permissions and
modification times. So `-a`, `-r`, `-l`, `-p`, `-t`, `-g`, `-o` and `-D` are
accepted, but they don't change anything. File ownership is not synced.

Supported rsync options:

```
-v, --verbose, -i       list what changes
-q, --quiet             no progress line or summary
-n, --dry-run           show what would change
-c, --checksum          compare by content instead of size and mtime
-u, --update            skip files that are newer on the receiver
    --ignore-existing   skip files that already exist on the receiver
    --size-only         skip files whose size matches
    --modify-window=N   treat mtimes within N seconds as equal
-W, --whole-file        never use delta transfer
    --delete            delete receiver files that are gone on the sender
-f, --filter=RULE       rsync filter rules, including dir-merge (see below)
    --exclude, --include, --exclude-from, --include-from, -F
-e, --rsh=CMD           ssh command, e.g. "ssh -p 2222"
-z, --compress          accepted; zstd compression is on by default
    --compress-level=N  zstd level 1-4, 0 disables
    --no-compress
```

Options that rift can't honour yet are rejected rather than silently
ignored: `-H`, `-A`, `-X`, `-L`, `-R`, `-b`, `--delete-excluded`,
`--existing`, `--bwlimit`, `--remove-source-files` and `--cvs-exclude`.

rift's own options:

```
-j, --conns=N           maximum connections, 1-32 (default 32; auto-sized)
    --rich             live overall and per-file progress on a terminal
    --direct           experimental TLS 1.3 TCP data path, with SSH fallback
    --gitignore         send exactly what git would (see below)
    --delta-min=SIZE    smallest file to delta-transfer (default 128K)
    --no-fast-cipher    don't ask SSH for AES-GCM
    --persist           keep the agent and server sessions for reuse (15 min idle)
    --no-persist        close sessions after each sync (default)
```

Transfers are one-shot by default: server processes and connections close when
the sync finishes. Use `rift --persist ./ me@server:/code/project` to keep the
agent and sessions available for later transfers. Watch mode also requires
`--persist` to reuse sessions between syncs. If both persistence flags are
given, the last one wins.

Run `rift cleanup` to stop all of your persistent rift agents and rift SSH
masters, including those left by older builds. This interrupts transfers using
those sessions and closes their remote server streams. It removes stale sockets
from `~/.rift` while keeping installed binaries, logs and lock files.
Use `rift cleanup --dry-run` to preview the process and socket counts.

Shutdown closes server streams and reaps owned subprocesses before returning.
Cancellation terminates SSH sessions and helper commands, including their
children. `SIGINT`, `SIGTERM`, and `SIGHUP` initiate cleanup;
a second signal uses the default action to force exit. Explicit `--persist`
sessions remain available until their idle timeout or `rift cleanup`.

`SIGKILL` cannot be caught, so killing rift itself with `kill -9` skips its
cleanup. macOS processes in `UE` (uninterruptible kernel wait while exiting)
can remain even after `SIGKILL`; rift cannot force the kernel to release them.
If they persist after the underlying I/O recovers, a reboot may be needed.

Use `rift --rich ./ me@server:/code/project` for live progress bars, file
names, transfer speed and ETA. The TUI uses Bubble Tea and Bubbles progress
bars. Active files appear first; queued and completed files fill the remaining
terminal rows. It also works with `-v`
and `rift watch`. Redirected output and `TERM=dumb` use plain output;
`--quiet` suppresses progress, `--dry-run` keeps its change list, and
`NO_COLOR` disables color.

### Direct TCP (experimental)

```sh
rift --direct ./ me@server:/code/project
```

Sync uses SSH by default. Use `--direct` to try the same TLS 1.3 transport
that `rift cp` uses. SSH authenticates the host and user, starts the matching
server, and delivers a temporary certificate and client credential. The SSH
session owns the listener and all its TCP streams. Each transfer sets up
fresh credentials, including when using the persistent sync agent.

The client resolves SSH aliases with `ssh -G`. A firewall or ProxyJump setup
can prevent access to the temporary TCP port. If the initial connection fails,
Rift keeps using SSH. Additional workers can also fall back individually.
A failed transfer reports an error instead of replaying writes. Set
`RIFT_DEBUG=1` to check whether the primary connection negotiated TLS.

See [direct transport security](docs/direct-security.md) for trust assumptions,
listener lifetime, and limits.

### Filters

rift implements rsync's filter rules: `-`, `+`, `P` (protect), `R` (risk),
`H` (hide) and `S` (show), along with their modifiers, the `***` suffix, `.`
merge files and `:` per-directory merge files. The first matching rule wins,
just as in rsync, and excluded files are also protected from `--delete`.

`--filter=':- .gitignore'` reads `.gitignore` files with real gitignore
semantics. That covers `!` negation, patterns anchored by a slash, and deeper
files overriding shallower ones.

`--gitignore` is a separate mode that asks git directly. It sends every file
that `git ls-files --cached --others --exclude-standard` lists. With
`--delete`, it never removes ignored files or `.git` on the remote, so build
outputs that live there survive.

### Debugging

`RIFT_DEBUG=1` prints a timestamped trace of each phase: connect, scans,
plan, transfer and teardown. `RIFT_PROFILE=dir` writes CPU profiles for the
client and any local server processes into `dir`.

Exit status is 0 on success, 23 if some files failed, and 1 on a fatal error.

## Benchmark it yourself

Build `rift-bench` with `make`.

### Benchmark a copy

```sh
rift-bench -cp -runs 3 ./archive.tar me@server
```

This compares `scp`, `rift cp --ssh`, and `rift cp` with TLS 1.3. Each run
opens fresh connections after Rift installs the server. The benchmark rotates
the order, verifies the copied contents outside the timed interval, and reports
the median time for each command. If the primary TLS connection falls back to
SSH, the benchmark stops and reports the fallback.

You can also pass a directory of regular files. The benchmark rejects symlinks
because `scp -r` follows them and Rift copies the links themselves.

### Benchmark directory sync

```sh
rift-bench ~/code/myrepo me@server -- --filter=':- .gitignore'
```

It pushes the directory into a fresh scratch directory under `/tmp` on the
server with rsync and with rift. It times a fresh copy, a no-op, touched
files, edited files, deleted files, a new 256 MiB file, and small edits
inside that file. Each scenario runs three times, the order alternates
between runs, and the median is reported. After every scenario it checks
that both destinations match: same files, sizes, modes, mtimes and
checksums.

Your source directory is never modified. Scenarios that change files work on
a scratch copy, cloned on APFS so it costs almost nothing. The remote scratch
directory is removed at the end, and that still happens on Ctrl-C.

Both tools get the same SSH cipher settings and both reuse a warm connection,
so the comparison is between the tools and not SSH configurations. Pass
`-cold` to make every run pay for a full handshake. The rsync in macOS is
openrsync. For a fair fight, run `brew install rsync` and pass
`-rsync /opt/homebrew/bin/rsync`. Run `rift-bench -h` for the full option
list.

## Limitations

- Sync accepts one local directory source. Use `rift cp` for single files,
  downloads, multiple local sources, and remote-to-remote copies.
- No hard links, ACLs, extended attributes or ownership.
- Linux and macOS, on both ends.
- The wire protocol isn't stable. That only matters if you mix builds: each
  client installs a server keyed to its own build, so both ends always match.

## Publish a release

Versions use Semantic Versioning with stable tags such as `v0.1.0`. Bump the
patch for fixes, minor for features, and major for breaking changes. Protocol
versions are tracked separately in `internal/proto/proto.go`.

Releases are manual. After merging these changes to `main`, open the repository's
**Actions → CI and releases → Run workflow**, select `main`, enter a new version
(for example, `v0.1.0`), and run it. There is no scheduled release or automatic
release on push. You do not need to create a tag yourself.

GitHub Actions runs vet, race tests, and installer checks on Linux and macOS,
then cross-compiles static binaries for all four platforms. It creates the
version tag at the tested commit and publishes a
GitHub Release with generated release notes, the versioned bundle,
`checksums.txt`, and `install.sh`. The tag is embedded in `rift --version`;
all binaries share the commit ID so clients deploy matching servers. No
additional release secrets are needed beyond the workflow's `GITHUB_TOKEN`.
The curl command becomes available after the first release is published.

To build the same assets locally without publishing:

```sh
make release VERSION=v0.1.0  # outputs to dist/
```

## License

[MIT](LICENSE)
