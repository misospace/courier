// Command msui-vendor maintains the vendored Misospace design-system assets
// under internal/console/static/vendor/misospace-ui: verify (offline gate),
// reanchor (compare the tree against the pinned release), and update (move
// the tree to a new version under an operator-supplied digest).
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/misospace/courier/internal/msuivendor"
)

const defaultVendorDir = "internal/console/static/vendor/misospace-ui"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "msui-vendor:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: msui-vendor <verify|reanchor|update [--version X.Y.Z --digest <sha256>]>")
	}
	cmd, rest := args[0], args[1:]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	vendorDir := fs.String("vendor-dir", defaultVendorDir, "vendor tree path, relative to the repo root")
	version := fs.String("version", "", "release version X.Y.Z (update only)")
	digest := fs.String("digest", "", "operator-supplied sha256 of the release tarball (update only)")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}

	switch cmd {
	case "verify":
		if err := msuivendor.VerifyTree(*vendorDir); err != nil {
			return err
		}
		fmt.Println("ok: vendor tree verified")
		return nil
	case "reanchor":
		if err := msuivendor.VerifyTree(*vendorDir); err != nil {
			return err
		}
		pin, err := msuivendor.ReadPin(*vendorDir)
		if err != nil {
			return err
		}
		tarball, err := msuivendor.Download(msuivendor.CanonicalReleaseURL(pin.Version))
		if err != nil {
			return err
		}
		if err := msuivendor.VerifyAgainstRelease(*vendorDir, tarball); err != nil {
			return err
		}
		fmt.Printf("ok: vendor tree matches release %s\n", pin.Version)
		return nil
	case "update":
		if *version == "" || *digest == "" {
			return fmt.Errorf("update requires --version and --digest")
		}
		if err := msuivendor.Update(*vendorDir, *version, *digest, msuivendor.Download); err != nil {
			return err
		}
		fmt.Printf("ok: vendor tree updated to %s\n", *version)
		return nil
	default:
		return fmt.Errorf("unknown command %q: want verify, reanchor, or update", cmd)
	}
}
