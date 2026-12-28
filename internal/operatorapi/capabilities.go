package operatorapi

import (
	"net/http"

	"github.com/misospace/courier/internal/precondition"
)

// Capabilities is the action API's capability report, served on PathCapabilities.
// A frontend probes it before sending a versioned precondition token: the report
// names the precondition wire generation this server understands, so a console
// paired with an older action API stays on the legacy token instead of carrying
// a versioned one the API would refuse as a precondition mismatch. The report is
// static configuration data — no run, no cluster contact, no credential
// material.
//
// PreconditionVersion is the precondition wire generation the server
// understands: at or above precondition.PreconditionVersion a caller may send
// the lineage-bound v2: token; below it — or an absent field, which an older
// peer never sends — the legacy attempt-only token is the wire.
type Capabilities struct {
	PreconditionVersion int `json:"preconditionVersion"`
}

// handleCapabilities serves GET /v1/capabilities. Authentication and the rate
// budget wrap it with the action routes — the same bearer token they answer to —
// but it reads no run and takes no action slot: it answers from the server's own
// construction.
func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, Capabilities{PreconditionVersion: precondition.PreconditionVersion})
}
