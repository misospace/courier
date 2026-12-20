package extcap

import (
	"errors"
	"net/http"
	"testing"
)

// TestNewHTTPClientRefusesRedirects exercises the policy itself, not only its
// effect through one adapter's fetch chain.
func TestNewHTTPClientRefusesRedirects(t *testing.T) {
	err := NewHTTPClient().CheckRedirect(&http.Request{Header: http.Header{}}, []*http.Request{{}})
	if !errors.Is(err, errRedirectRefused) {
		t.Fatalf("CheckRedirect error = %v, want errRedirectRefused", err)
	}
}
