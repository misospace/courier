//go:build !linux && !darwin

package msuivendor

import "errors"

func exchangeDirs(_, _ string) error {
	return errors.New("vendor updates require atomic directory exchange on Linux or macOS")
}
