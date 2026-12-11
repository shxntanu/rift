//go:build !darwin && !linux

package server

import "os"

func openDeltaOut(_ *os.File, _, tmp string) (*os.File, bool, error) {
	f, err := createFile(tmp, os.O_TRUNC, 0o600)
	return f, false, err
}
