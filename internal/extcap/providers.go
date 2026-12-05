package extcap

import (
	"net/http"
)

// providerSpec describes one builtin adapter through provider-neutral fields:
// default endpoint origin and constructor. Core validation and construction
// resolve providers only through this table, so a new adapter is one entry
// here plus its own file, never an edit to the core paths.
type providerSpec struct {
	defaultBaseURL string
	newProvider    func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error)
}

var builtinProviders = map[string]providerSpec{
	ProviderMiniMax: {
		defaultBaseURL: MiniMaxDefaultBaseURL,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newMiniMaxProvider(cfg, client, lookup)
		},
	},
}
