package msuivendor

import "golang.org/x/sys/unix"

func exchangeDirs(staged, live string) error {
	return unix.RenamexNp(staged, live, unix.RENAME_SWAP)
}
