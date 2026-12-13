//go:build !linux

package protocol

import "errors"

// errSubreaperUnsupported is returned on platforms without the prctl call;
// the worker runs on Linux only.
var errSubreaperUnsupported = errors.New("protocol: child-subreaper adoption is unavailable on this platform")

// becomeChildSubreaper exists for the build graph only: on any platform
// without it, directChildPIDs has already failed (there is no /proc to
// enumerate), so ArmAdoptedChildReaper never reaches this call.
func becomeChildSubreaper() error {
	return errSubreaperUnsupported
}
