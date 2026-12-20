// Package httpserve carries the one listener lifecycle every Courier HTTP
// endpoint shares: serve until the governing context is done, then shut down
// gracefully. Handler wiring and the per-endpoint timeouts stay with the
// endpoint; only the serve/shutdown mechanics live here.
package httpserve

import (
	"context"
	"net"
	"net/http"
	"time"
)

// shutdownGrace bounds the graceful drain when the governing context ends:
// in-flight requests get this long to finish before the listener closes
// underneath them.
const shutdownGrace = 10 * time.Second

// ServeUntil serves on ln until ctx is done, then drains srv with the bounded
// grace and returns nil for a clean operator stop. A serve error other than
// http.ErrServerClosed is returned as-is. The listener is closed on both
// paths; shutdown failures during the operator stop are discarded, because
// the context is already done and there is no caller left to retry.
func ServeUntil(ctx context.Context, srv *http.Server, ln net.Listener) error {
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		_ = ln.Close()
		return nil
	case err := <-errCh:
		_ = ln.Close()
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	}
}
