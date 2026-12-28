package extcap

import (
	"net/http"
)

// providerSpec describes one builtin adapter through provider-neutral fields:
// default endpoint origin, the quota model it measures, which check fields it
// requires or forbids, and its constructor. Core validation and construction
// resolve providers only through this table, so a new adapter is one entry here
// plus its own file, never an edit to the core paths.
type providerSpec struct {
	defaultBaseURL string
	// measuredModel pins a provider with exactly one meaningful quota model:
	// an empty cfg.ModelName defaults to it and any other value is rejected.
	// A provider with no per-model quota leaves it empty and chooses below.
	measuredModel string
	// requiresModel, with an empty measuredModel, makes modelName mandatory:
	// a provider whose quota is metered per a freely chosen model. A provider
	// with no model dimension leaves both empty and rejects any modelName.
	requiresModel bool
	// requiresCredential makes a credential Secret reference mandatory.
	requiresCredential bool
	// requiresQuery makes a query expression mandatory and forbids one where
	// it is false.
	requiresQuery bool
	// requiresSampleAge makes MaxSampleAgeSeconds mandatory and forbids it
	// where false.
	requiresSampleAge bool
	// allowInsecureBaseURL permits a plain http baseURL when the check carries
	// no credential, so an unauthenticated in-cluster endpoint is reachable
	// without ever sending a bearer in cleartext (#982).
	allowInsecureBaseURL bool
	// unixSocketEndpoint marks a provider whose baseURL is an explicit
	// unix:// socket path rather than an HTTP origin, so it is validated
	// with the Unix-socket rules instead of the http/https ones (#985).
	unixSocketEndpoint bool
	// forbidsCredential rejects a credential Secret reference: the provider
	// presents no bearer anywhere, so configuring one is a wiring mistake
	// that would fake an authentication the transport never enforces (#985).
	forbidsCredential bool
	// requiresAccountID rejects an empty account pin (#985).
	requiresAccountID bool
	// supportsAccountID marks a provider whose reading names the account it
	// belongs to, so a check can pin that account and a reading for another
	// account fails closed (#985).
	supportsAccountID bool
	newProvider       func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error)
}

var builtinProviders = map[string]providerSpec{
	ProviderMiniMax: {
		defaultBaseURL:     miniMaxDefaultBaseURL,
		measuredModel:      minimaxCodingModel,
		requiresCredential: true,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newMiniMaxProvider(cfg, client, lookup)
		},
	},
	ProviderPrometheus: {
		requiresQuery:        true,
		requiresSampleAge:    true,
		allowInsecureBaseURL: true,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newPrometheusProvider(cfg, client, lookup)
		},
	},
	ProviderCodex: {
		unixSocketEndpoint: true,
		forbidsCredential:  true,
		requiresAccountID:  true,
		supportsAccountID:  true,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newCodexProvider(cfg, client, lookup)
		},
	},
	// The coding-plan prompt pool is shared across models, so the check
	// names no model and the adapter rejects one.
	ProviderZai: {
		defaultBaseURL:     zaiDefaultBaseURL,
		requiresCredential: true,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newZaiProvider(cfg, client, lookup)
		},
	},
	// The quota document is account-wide, so the check names no model and
	// the adapter rejects one.
	ProviderNeuralwatt: {
		defaultBaseURL:     neuralwattDefaultBaseURL,
		requiresCredential: true,
		newProvider: func(cfg CheckConfig, client *http.Client, lookup TokenFunc) (Provider, error) {
			return newNeuralwattProvider(cfg, client, lookup)
		},
	},
}
