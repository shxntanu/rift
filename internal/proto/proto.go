// Package proto implements rift's framed binary wire protocol.
//
// Every frame is a 1-byte message type followed by a 4-byte little-endian
// payload length and the payload. After the handshake both directions are
// optionally wrapped in a zstd stream; frames are flushed explicitly so many
// small frames coalesce into a single compressed block on the wire.
package proto

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Version is bumped whenever the wire format changes incompatibly.
const Version = 4

// Magic is written raw by the server as the very first bytes of a session.
const Magic = "RIFT!"

// MaxFrame bounds a single frame so a corrupt stream cannot force a huge allocation.
const MaxFrame = 64 << 20

// ChunkSize is the unit of file data carried by one frame.
const ChunkSize = 1 << 20

// Type identifies a message.
type Type uint8

// Message types. C→S are sent by the client, S→C by the server.
const (
	THello       Type = iota + 1 // C→S version, session, root, compression level, direct flag
	THelloOK                     // S→C version, goos, goarch, absolute root, direct port, optional key and certificate, optional copy name
	TScan                        // C→S exclude patterns
	TScanEntries                 // S→C batch of entries
	TScanDone                    // S→C entry count
	THashReq                     // C→S request id, paths
	THashResp                    // S→C request id, hashes
	TMkdirs                      // C→S directories to create
	TPut                         // C→S whole small file
	TSymlink                     // C→S create/replace symlink
	TRangeWrite                  // C→S write a slice of a large file into its temp file
	TRangeClose                  // C→S done with a range on this connection
	TRangeAck                    // S→C bytes written for a closed range
	TFinalize                    // C→S rename a fully written temp file into place
	TSigReq                      // C→S request content-defined chunk signature
	TSig                         // S→C chunk signature
	TDeltaBegin                  // C→S start reconstructing a file from its basis
	TDeltaCopy                   // C→S copy a basis range
	TDeltaData                   // C→S literal bytes
	TDeltaEnd                    // C→S verify and finalize the reconstruction
	TMeta                        // C→S set mode/mtime
	TDelete                      // C→S remove paths
	TSync                        // C→S barrier
	TSyncAck                     // S→C barrier reply
	TError                       // S→C error report
	TNewSession                  // C→S session id, root; compression stays negotiated
	TReadRange                   // C→S source path, offset and length
	TReadData                    // S→C exact bytes for one outstanding read
)

// Error codes carried by TError.
const (
	CodeGeneric     uint8 = 1
	CodeDeltaFailed uint8 = 2 // reconstruction failed; client should resend in full
	CodeFatal       uint8 = 3
)

// Put flags.
const (
	PutNew uint8 = 1 << iota // destination did not exist; write in place without temp+rename
)

// Hello flags.
const (
	HelloDirect   uint8 = 1 << iota // request direct TCP listener
	HelloCache                      // retain watched scan cache across sessions
	HelloCopy                       // resolve a copy destination on the primary connection
	HelloSource                     // scan and read a remote source
	HelloCopyTree                   // reject destination directory symlinks before writing children
)

// Delete flags.
const (
	DeleteRecursive uint8 = 1 << iota
)

// Conn is a framed, optionally compressed, bidirectional message stream.
// Send and Flush serialize concurrent writers. Recv has a single owner.
// Compression setup and shutdown require all writers to have stopped.
type Conn struct {
	writeMu sync.Mutex
	raw     io.ReadWriteCloser
	bw      *bufio.Writer
	zw      *zstd.Encoder
	zlevel  int
	w       io.Writer
	br      *bufio.Reader
	zr      *zstd.Decoder
	r       io.Reader

	hdr  [5]byte
	rhdr [5]byte
	rbuf []byte
}

type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }

var (
	bwPool = sync.Pool{
		New: func() any { return bufio.NewWriterSize(io.Discard, 256<<10) },
	}
	brPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(eofReader{}, 256<<10) },
	}
	zstdEncPools [5]sync.Pool // indexed by level 1..4
	zstdDecPool  sync.Pool
)

func getZstdEncoder(level int, w io.Writer) (*zstd.Encoder, error) {
	if level >= 1 && level < len(zstdEncPools) {
		if v := zstdEncPools[level].Get(); v != nil {
			zw := v.(*zstd.Encoder)
			zw.Reset(w)
			return zw, nil
		}
	}
	return zstd.NewWriter(w,
		zstd.WithEncoderLevel(zstd.EncoderLevel(level)),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(1<<22),
	)
}

func putZstdEncoder(level int, zw *zstd.Encoder) {
	if level >= 1 && level < len(zstdEncPools) {
		zw.Reset(io.Discard)
		zstdEncPools[level].Put(zw)
	}
}

func getZstdDecoder(r io.Reader) (*zstd.Decoder, error) {
	if v := zstdDecPool.Get(); v != nil {
		zr := v.(*zstd.Decoder)
		if err := zr.Reset(r); err == nil {
			return zr, nil
		}
		zr.Close()
	}
	return zstd.NewReader(r,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(1<<26),
	)
}

func putZstdDecoder(zr *zstd.Decoder) {
	if err := zr.Reset(eofReader{}); err == nil {
		zstdDecPool.Put(zr)
	} else {
		zr.Close()
	}
}

// NewConn wraps raw in an uncompressed framed connection.
func NewConn(raw io.ReadWriteCloser) *Conn {
	bw := bwPool.Get().(*bufio.Writer)
	bw.Reset(raw)
	br := brPool.Get().(*bufio.Reader)
	br.Reset(raw)
	c := &Conn{
		raw: raw,
		bw:  bw,
		br:  br,
	}
	c.w = c.bw
	c.r = c.br
	return c
}

// EnableWriteCompression switches outgoing frames to zstd at the given level
// (1=fastest .. 4=best). Previously buffered frames remain uncompressed, so the
// compression boundary does not require a flush.
// A raw hello and a compressed scan can share one flush.
func (c *Conn) EnableWriteCompression(level int) error {
	zw, err := getZstdEncoder(level, c.bw)
	if err != nil {
		return fmt.Errorf("zstd writer: %w", err)
	}
	c.zw, c.zlevel, c.w = zw, level, zw
	return nil
}

// EnableReadCompression switches incoming frames to zstd. Call it after
// receiving the peer's last uncompressed frame; buffered bytes are preserved.
// Receive the raw hello reply before switching this half.
func (c *Conn) EnableReadCompression() error {
	zr, err := getZstdDecoder(c.br)
	if err != nil {
		return fmt.Errorf("zstd reader: %w", err)
	}
	c.zr, c.r = zr, zr
	return nil
}

// EnableCompression switches both directions to zstd at the given level.
// Each peer must switch at the corresponding frame boundaries.
func (c *Conn) EnableCompression(level int) error {
	if err := c.EnableWriteCompression(level); err != nil {
		return err
	}
	return c.EnableReadCompression()
}

// Send writes one frame whose payload is the concatenation of parts.
func (c *Conn) Send(t Type, parts ...[]byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	if n > MaxFrame {
		return fmt.Errorf("frame too large: %d", n)
	}
	c.hdr[0] = byte(t)
	binary.LittleEndian.PutUint32(c.hdr[1:], uint32(n))
	if _, err := c.w.Write(c.hdr[:]); err != nil {
		return err
	}
	for _, p := range parts {
		if _, err := c.w.Write(p); err != nil {
			return err
		}
	}
	return nil
}

// Flush pushes all buffered frames to the peer.
func (c *Conn) Flush() error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.zw != nil {
		if err := c.zw.Flush(); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

// Recv reads the next frame. The returned payload is only valid until the
// next call to Recv.
func (c *Conn) Recv() (Type, []byte, error) {
	if n, err := io.ReadFull(c.r, c.rhdr[:]); err != nil {
		// The peer hanging up between frames is a clean end of stream, even
		// if its compressed stream was not formally terminated.
		if n == 0 && errors.Is(err, io.ErrUnexpectedEOF) {
			err = io.EOF
		}
		return 0, nil, err
	}
	n := binary.LittleEndian.Uint32(c.rhdr[1:])
	if n > MaxFrame {
		return 0, nil, fmt.Errorf("frame too large: %d", n)
	}
	if cap(c.rbuf) < int(n) {
		c.rbuf = make([]byte, n, max(int(n), 64<<10))
	}
	buf := c.rbuf[:n]
	if _, err := io.ReadFull(c.r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	return Type(c.rhdr[0]), buf, nil
}

// CloseWrite terminates the outgoing stream and half-closes the transport
// so the peer sees a clean EOF. Receiving keeps working until the peer
// hangs up.
func (c *Conn) CloseWrite() error {
	c.writeMu.Lock()
	var zerr error
	if c.zw != nil {
		zerr = c.zw.Close()
		putZstdEncoder(c.zlevel, c.zw)
		c.zw = nil
		c.w = c.bw
	}
	var ferr error
	if c.bw != nil {
		ferr = c.bw.Flush()
	}
	c.writeMu.Unlock()
	if zerr != nil {
		return zerr
	}
	if ferr != nil {
		return ferr
	}
	if cw, ok := c.raw.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Close releases the connection. Recv must no longer be in use.
func (c *Conn) Close() error {
	c.writeMu.Lock()
	if c.zw != nil {
		_ = c.zw.Close()
		putZstdEncoder(c.zlevel, c.zw)
		c.zw = nil
	}
	if c.bw != nil {
		c.bw.Reset(io.Discard)
		bwPool.Put(c.bw)
		c.bw = nil
	}
	c.writeMu.Unlock()
	if c.zr != nil {
		putZstdDecoder(c.zr)
		c.zr = nil
	}
	if c.br != nil {
		c.br.Reset(eofReader{})
		brPool.Put(c.br)
		c.br = nil
	}
	return c.raw.Close()
}

// Enc is an append-only payload encoder.
type Enc struct{ B []byte }

// Reset clears the buffer, keeping its capacity.
func (e *Enc) Reset() { e.B = e.B[:0] }

// U8 appends a byte.
func (e *Enc) U8(v uint8) { e.B = append(e.B, v) }

// Uvarint appends an unsigned varint.
func (e *Enc) Uvarint(v uint64) { e.B = binary.AppendUvarint(e.B, v) }

// Varint appends a signed varint.
func (e *Enc) Varint(v int64) { e.B = binary.AppendVarint(e.B, v) }

// U64 appends a fixed 8-byte little-endian integer.
func (e *Enc) U64(v uint64) { e.B = binary.LittleEndian.AppendUint64(e.B, v) }

// Str appends a length-prefixed string.
func (e *Enc) Str(s string) {
	e.Uvarint(uint64(len(s)))
	e.B = append(e.B, s...)
}

// Bytes appends a length-prefixed byte slice.
func (e *Enc) Bytes(b []byte) {
	e.Uvarint(uint64(len(b)))
	e.B = append(e.B, b...)
}

// Hash appends a 128-bit hash.
func (e *Enc) Hash(h Hash) {
	e.U64(h.Hi)
	e.U64(h.Lo)
}

// Dec decodes a payload. Errors are sticky: after the first failure every
// accessor returns a zero value and Err reports the problem.
type Dec struct {
	B   []byte
	Err error
}

var errShort = errors.New("proto: truncated payload")

func (d *Dec) fail() {
	if d.Err == nil {
		d.Err = errShort
	}
	d.B = nil
}

// U8 reads a byte.
func (d *Dec) U8() uint8 {
	if len(d.B) < 1 {
		d.fail()
		return 0
	}
	v := d.B[0]
	d.B = d.B[1:]
	return v
}

// Uvarint reads an unsigned varint.
func (d *Dec) Uvarint() uint64 {
	v, n := binary.Uvarint(d.B)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.B = d.B[n:]
	return v
}

// Varint reads a signed varint.
func (d *Dec) Varint() int64 {
	v, n := binary.Varint(d.B)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.B = d.B[n:]
	return v
}

// U64 reads a fixed 8-byte integer.
func (d *Dec) U64() uint64 {
	if len(d.B) < 8 {
		d.fail()
		return 0
	}
	v := binary.LittleEndian.Uint64(d.B)
	d.B = d.B[8:]
	return v
}

// BytesRef reads a length-prefixed byte slice without copying.
func (d *Dec) BytesRef() []byte {
	n := d.Uvarint()
	if uint64(len(d.B)) < n {
		d.fail()
		return nil
	}
	b := d.B[:n]
	d.B = d.B[n:]
	return b
}

// Str reads a length-prefixed string.
func (d *Dec) Str() string { return string(d.BytesRef()) }

// Hash reads a 128-bit hash.
func (d *Dec) Hash() Hash {
	hi := d.U64()
	lo := d.U64()
	return Hash{Hi: hi, Lo: lo}
}

// Rest returns the remaining undecoded bytes.
func (d *Dec) Rest() []byte {
	b := d.B
	d.B = nil
	return b
}

// Hash is a 128-bit content hash (XXH3-128).
type Hash struct{ Hi, Lo uint64 }
