//go:build darwin

package server

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func openDeltaOut(_ *os.File, abs, tmp string) (*os.File, bool, error) {
	_ = os.Remove(tmp)
	err := unix.Clonefile(abs, tmp, unix.CLONE_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		if merr := mkdirAll(filepath.Dir(tmp), 0o755); merr == nil {
			err = unix.Clonefile(abs, tmp, unix.CLONE_NOFOLLOW)
		}
	}
	if err == nil {
		if cerr := os.Chmod(tmp, 0o600); cerr == nil {
			if f, oerr := os.OpenFile(tmp, os.O_RDWR, 0); oerr == nil {
				return f, true, nil
			}
		}
		_ = os.Remove(tmp)
	}
	f, err := createFile(tmp, os.O_TRUNC, 0o600)
	return f, false, err
}
