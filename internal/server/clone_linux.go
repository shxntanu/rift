//go:build linux

package server

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func openDeltaOut(basis *os.File, _, tmp string) (*os.File, bool, error) {
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil && errors.Is(err, os.ErrNotExist) {
		if merr := mkdirAll(filepath.Dir(tmp), 0o755); merr == nil {
			f, err = os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		}
	}
	if err != nil {
		return nil, false, err
	}
	var cloneErr error
	srcConn, serr := basis.SyscallConn()
	dstConn, derr := f.SyscallConn()
	if serr == nil && derr == nil {
		_ = srcConn.Control(func(srcFD uintptr) {
			_ = dstConn.Control(func(dstFD uintptr) {
				cloneErr = unix.IoctlFileClone(int(dstFD), int(srcFD))
			})
		})
		if cloneErr == nil {
			return f, true, nil
		}
	}
	return f, false, nil
}
