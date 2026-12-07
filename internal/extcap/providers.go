package extcap

import (
	"net/http"
)

// providerSpec describes one builtin adapter through provider-neutral fields:
// default endpoint origin, the quota model it measures, and constructor. Core
// validation and construction resolve providers only through this table, so a
// new adapter is one entry here plus its own file, never an edit to the core
// paths.
type providerSpec struct {
	defaultBaseURL string
	// measuredModel pins a provider with exactly one meaningful quota model:
	// an empty cfg.ModelName defaults to it and any other value is rejected.
	// Empty means the check chooses the model name freely.
	measuredModel string
	newProvider   func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error)
}

var builtinProviders = map[string]providerSpec{
	ProviderMiniMax: {
		defaultBaseURL: miniMaxDefaultBaseURL,
		measuredModel:  minimaxCodingModel,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newMiniMaxProvider(cfg, client, lookup)
		},
	},
}
