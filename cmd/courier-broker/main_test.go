package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/broker"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/topology"
)

type installationSourceFunc func(context.Context, string) (string, time.Time, error)

func (f installationSourceFunc) InstallationToken(ctx context.Context, repository string) (string, time.Time, error) {
	return f(ctx, repository)
}

func (f installationSourceFunc) PublisherLogin(context.Context) (string, error) {
	return "courier-app[bot]", nil
}

func TestGitCredentialsForModeBindsPinnedRepositories(t *testing.T) {
	var asked []string
	source := installationSourceFunc(func(_ context.Context, repository string) (string, time.Time, error) {
		asked = append(asked, repository)
		return "installation-token", time.Now().Add(time.Hour), nil
	})
	credentials := gitCredentialsForMode(true, source, []string{"org/base", "Org/Work"}, &brokerEnv{})
	for _, tc := range []struct{ asked, wantIdentity string }{
		{"org/base", "org/base"},
		{"Org/Work", "Org/Work"},
		{"ORG/BASE", "org/base"},
		{"org/work", "Org/Work"},
	} {
		got, err := credentials.Credentials(context.Background(), tc.asked)
		if err != nil || got.Username != topology.DefaultGitUsername || got.Token != "installation-token" {
			t.Fatalf("installation Credentials(%q) = %+v, %v", tc.asked, got, err)
		}
		if asked[len(asked)-1] != tc.wantIdentity {
			t.Fatalf("Credentials(%q) asked the source for %q, want the canonical pinned identity %q", tc.asked, asked[len(asked)-1], tc.wantIdentity)
		}
	}
	if _, err := credentials.Credentials(context.Background(), "other/project"); err == nil {
		t.Fatal("installation git credentials served a repository outside the pinned set")
	}
	if len(asked) != 4 {
		t.Fatalf("unpinned ask reached the source: %v", asked)
	}
	static := gitCredentialsForMode(false, nil, []string{"org/base"}, &brokerEnv{gitUsername: "deployment-user", gitToken: "static-token"})
	got, err := static.Credentials(context.Background(), "anything/at")
	if err != nil || got.Username != "deployment-user" || got.Token != "static-token" {
		t.Fatalf("static Credentials() = %+v, %v", got, err)
	}
}

func TestResolveCredentialModeInstallationToken(t *testing.T) {
	policy := &courierv1alpha1.PublicationPolicy{BaseRepo: "Acme/widgets", WorkRepo: "acme/fork"}
	document := &topology.BrokerPolicyDocument{
		PublicationPolicy: policy,
		InstallationToken: &topology.InstallationTokenSecretRef{SecretKey: topology.CredKeyInstallationToken},
	}
	if appMode, err := resolveCredentialMode(document, &brokerEnv{}); err != nil || !appMode {
		t.Fatalf("resolveCredentialMode = %v, %v; want App mode", appMode, err)
	}
	policy.WorkRepo = "other/fork"
	if _, err := resolveCredentialMode(document, &brokerEnv{}); err == nil || err.Error() != "courier-broker: installation token serves a single repository owner" {
		t.Fatalf("cross-owner resolveCredentialMode error = %v", err)
	}
	policy.WorkRepo = "acme/fork"
	if _, err := resolveCredentialMode(document, &brokerEnv{forgeAPIToken: "static"}); err == nil {
		t.Fatal("App mode accepted static credentials")
	}
}

func TestRunFailsClosedWithoutOperatorWiring(t *testing.T) {
	if err := runArgs(nil); err == nil || !strings.Contains(err.Error(), "requires address") {
		t.Fatalf("run() error = %v, want missing configuration", err)
	}
}

func TestVerifyProjectionRejectsMismatch(t *testing.T) {
	registration := &forge.Registration{
		Name:     "github",
		Type:     "github",
		Endpoint: "https://api.github.com/",
		Credentials: map[string]forge.CredentialRef{
			forge.PurposeForgeAPI: {SecretName: "src", Key: "token"},
		},
		Serves: []string{"*"},
	}
	projection := registration.Projection()
	document := &topology.BrokerPolicyDocument{
		PublicationPolicy: &courierv1alpha1.PublicationPolicy{
			ProviderConfigRef:   projection.Name,
			ProviderEndpoint:    projection.Endpoint,
			CredentialRefDigest: projection.Digest,
		},
		Provider: projection,
	}
	env := &brokerEnv{
		namespace: "runs", podName: "r-broker",
		controlSA: "r-control", controlSAUID: "sa-uid",
		providerName: "github", providerType: "github",
		providerEndpt: projection.Endpoint, providerGitTpl: projection.GitTemplate,
		forgeAPIToken: "tok", gitToken: "tok", apiTokenFile: "/tmp/token",
	}
	if err := verifyProjection(env, document); err != nil {
		t.Fatalf("consistent projection must verify: %v", err)
	}

	tampered := env
	tampered.providerEndpt = "https://evil.example.test/"
	if err := verifyProjection(tampered, document); err == nil {
		t.Fatal("a swapped endpoint must refuse service")
	}
	tampered = env
	tampered.providerName = "other"
	if err := verifyProjection(tampered, document); err == nil {
		t.Fatal("a swapped provider name must refuse service")
	}

	// A digest that does not recompute from the projection is rejected.
	badDocument := *document
	badDocument.PublicationPolicy.CredentialRefDigest = "0000000000000000000000000000000000000000000000000000000000000000"
	if err := verifyProjection(env, &badDocument); err == nil {
		t.Fatal("digest mismatch must refuse service")
	}
}

func TestLoadPolicyDocumentIsStrict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.json")
	valid := `{"publicationPolicy":{"runUID":"u","providerConfigRef":"github","baseRepo":"a/b","baseRef":"main","baseOID":"x","workRepo":"a/b","workRef":"w"},"provider":{"name":"github","type":"github","endpoint":"https://api.github.com/","gitEndpointTemplate":"https://github.com/%s.git","gitUsername":"","credentials":{"forge-api":{"secretName":"s","key":"k"}},"digest":"d"}}`
	if err := os.WriteFile(path, []byte(valid), 0o600); err != nil {
		t.Fatal(err)
	}
	document, err := loadPolicyDocument(path)
	if err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	if document.Provider.Name != "github" {
		t.Fatalf("provider = %+v", document.Provider)
	}
	if err := os.WriteFile(path, []byte(`{"publicationPolicy":{},"provider":{},"extra":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadPolicyDocument(path); err == nil {
		t.Fatal("unknown fields must be rejected")
	}
}

func TestPinnedResolverOnlyServesPolicyRepositories(t *testing.T) {
	resolver := newPinnedResolver(broker.Policy{BaseRepo: "a/b", WorkRepo: "c/d"},
		forge.Projection{GitTemplate: "https://github.com/%s.git"})
	if endpoint, err := resolver.Endpoint(context.Background(), "a/b"); err != nil || endpoint != "https://github.com/a/b.git" {
		t.Fatalf("base endpoint = %q, %v", endpoint, err)
	}
	if _, err := resolver.Endpoint(context.Background(), "other/repo"); err == nil {
		t.Fatal("a repository outside the policy must have no endpoint")
	}
}

func TestNewProviderUsesRegisteredEndpoint(t *testing.T) {
	var gotPath, gotHost, gotAuth string
	var gotRequests int
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRequests++
		gotPath, gotHost, gotAuth = r.URL.Path, r.Host, r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":7,"full_name":"acme/widgets","default_branch":"main"}`)
	}))
	defer fixture.Close()

	tests := []struct {
		name     string
		endpoint string
		wantPath string
	}{
		{name: "enterprise API base with path prefix", endpoint: fixture.URL + "/api/v3", wantPath: "/api/v3/repos/acme/widgets"},
		{name: "host-only API base", endpoint: fixture.URL, wantPath: "/repos/acme/widgets"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := &brokerEnv{
				providerName:  "primary",
				providerType:  "github",
				providerEndpt: test.endpoint,
				forgeAPIToken: "broker-resolved-token",
			}
			document := &topology.BrokerPolicyDocument{
				Provider: forge.Projection{Name: "primary", Type: "github", Endpoint: test.endpoint},
			}
			provider, err := newProvider(env, document, false, nil, nil, false)
			if err != nil {
				t.Fatalf("newProvider: %v", err)
			}
			if got := provider.Config().Endpoint; got != test.endpoint {
				t.Fatalf("provider endpoint = %q, want %q", got, test.endpoint)
			}
			gotRequests = 0
			repo, err := provider.ResolveRepository(context.Background(), "acme/widgets")
			if err != nil || repo.Canonical != "acme/widgets" {
				t.Fatalf("resolve repository = %#v, %v", repo, err)
			}
			if gotRequests != 1 {
				t.Fatalf("fixture saw %d requests, want exactly one per read", gotRequests)
			}
			if gotHost != fixture.Listener.Addr().String() {
				t.Fatalf("request host = %q, want the registered fixture host %q", gotHost, fixture.Listener.Addr().String())
			}
			if gotPath != test.wantPath {
				t.Fatalf("request path = %q, want %q", gotPath, test.wantPath)
			}
			if gotAuth != "Bearer broker-resolved-token" {
				t.Fatalf("authorization = %q, want the broker-resolved credential", gotAuth)
			}
		})
	}

	env := &brokerEnv{providerName: "primary", providerType: "github", providerEndpt: "not a url", forgeAPIToken: "tok"}
	document := &topology.BrokerPolicyDocument{Provider: forge.Projection{Name: "primary", Endpoint: "not a url"}}
	if _, err := newProvider(env, document, false, nil, nil, false); err == nil {
		t.Fatal("a malformed registered endpoint must fail closed, not fall back to the public API")
	}
}

func TestPolicyMatchesDetectsDrift(t *testing.T) {
	persisted := &courierv1alpha1.PublicationPolicy{
		BaseRepo: "a/b", BaseRef: "main", BaseOID: "x",
		WorkRepo: "a/b", WorkRef: "w", WorkInitiallyAbsent: true,
	}
	resolved := broker.Policy{
		BaseRepo: "a/b", BaseRef: "main", BaseOID: "x",
		WorkRepo: "a/b", WorkRef: "w", WorkInitiallyAbsent: true,
		Mode: broker.ModeResolveIssue, Provider: "github", RunUID: "u",
	}
	if err := policyMatches(resolved, persisted); err != nil {
		t.Fatalf("equal policies must match: %v", err)
	}
	resolved.WorkRef = "moved"
	if err := policyMatches(resolved, persisted); err == nil {
		t.Fatal("drifted work ref must be refused")
	}
}

// TestTrustedStatusListenerCarriesInboundBounds: the trusted status listener
// must apply the broker's shared inbound HTTP bounds. Without them a client
// that completes the header read and then stalls, or that leaves an
// established connection idle, pins its connection, goroutine, and file
// descriptor for the broker pod's entire lifetime.
func TestTrustedStatusListenerCarriesInboundBounds(t *testing.T) {
	srv := newStatusServer("127.0.0.1:0", http.NotFoundHandler())
	got := map[string]time.Duration{
		"ReadHeaderTimeout": srv.ReadHeaderTimeout,
		"ReadTimeout":       srv.ReadTimeout,
		"WriteTimeout":      srv.WriteTimeout,
		"IdleTimeout":       srv.IdleTimeout,
	}
	want := map[string]time.Duration{
		"ReadHeaderTimeout": broker.InboundReadHeaderTimeout,
		"ReadTimeout":       broker.InboundReadTimeout,
		"WriteTimeout":      broker.InboundWriteTimeout,
		"IdleTimeout":       broker.InboundIdleTimeout,
	}
	for name, bound := range got {
		if bound <= 0 {
			t.Fatalf("status listener %s = %v, want a finite inbound bound", name, bound)
		}
		if bound != want[name] {
			t.Fatalf("status listener %s = %v, want the API listener's %v", name, bound, want[name])
		}
	}
	// The write bound must also stay above the trusted status handler's own
	// budget: the handler spends that budget on its TokenReview, live reads,
	// and forge read before it writes the answer, so a deadline that ended
	// the request first would cut off a healthy status write.
	if broker.InboundWriteTimeout <= broker.StatusRequestBudget {
		t.Fatalf("status listener write bound %v must exceed the trusted status handler's request budget %v", broker.InboundWriteTimeout, broker.StatusRequestBudget)
	}
}

// TestStatusListenerReclaimsIdleConnection: the trusted status listener must
// close an idle connection instead of holding its file descriptor and
// goroutine for the broker pod's lifetime. The inbound bounds are
// transport-level, so the plain listener below exercises the same server
// configuration production serves over TLS.
func TestStatusListenerReclaimsIdleConnection(t *testing.T) {
	srv := newStatusServer("127.0.0.1:0", http.NotFoundHandler())
	// The production wiring must carry the bound this test then compresses:
	// without it the listener would hold every idle connection open.
	if srv.IdleTimeout != broker.InboundIdleTimeout {
		t.Fatalf("status listener IdleTimeout = %v, want the API listener's %v", srv.IdleTimeout, broker.InboundIdleTimeout)
	}
	// Compress the idle bound so the regression does not wait a production window.
	bound := 500 * time.Millisecond
	srv.IdleTimeout = bound
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve() = %v", err)
		}
	})

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	request, err := http.NewRequest(http.MethodGet, "http://"+ln.Addr().String()+"/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte("GET /status HTTP/1.1\r\nHost: broker.test\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, request)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read response body: %v", err)
	}
	resp.Body.Close()

	// The connection is now idle: the server must close it at the idle bound
	// rather than hold it open. The read deadline is a test guard, not
	// evidence of closure: hitting it fails the test, because it means the
	// server left the connection open past the deadline.
	if err := conn.SetReadDeadline(time.Now().Add(bound + 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := reader.ReadByte(); err == nil {
		t.Fatal("idle connection was not closed by the idle bound")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("idle connection was never closed: read hit the test deadline after %v", time.Since(start))
	}
	// The close must be the idle bound firing, not an unrelated early close.
	if elapsed := time.Since(start); elapsed < bound/2 {
		t.Fatalf("connection closed after %v, before the %v idle bound could fire", elapsed, bound)
	}
}

// TestAssembleForgeRoutesModelReadsThroughReadScopedCredential pins the
// App-mode composition: the model-facing reader is served by the read-scoped
// credential profile while publication routes keep the write-capable profile,
// so the /v1/forge/call vocabulary cannot reach a write-capable token even if
// the route vocabulary regresses.
func TestAssembleForgeRoutesModelReadsThroughReadScopedCredential(t *testing.T) {
	var mu sync.Mutex
	auth := map[string]string{}
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth[r.Method+" "+r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/widgets/pulls":
			_, _ = io.WriteString(w, `{"number":1,"title":"t","body":"b","base":{"ref":"main","sha":"basesha","repo":{"full_name":"acme/widgets"}},"head":{"ref":"contribute/x","sha":"headsha","repo":{"full_name":"acme/widgets"}}}`)
		case r.URL.Path == "/repos/acme/widgets/issues/5":
			_, _ = io.WriteString(w, `{"number":5,"title":"t","body":"b","state":"open","html_url":"u"}`)
		default:
			_, _ = io.WriteString(w, `{"id":7,"full_name":"acme/widgets","default_branch":"main","owner":{"login":"acme"}}`)
		}
	}))
	defer fixture.Close()

	document, err := json.Marshal(topology.InstallationTokenDocument{
		Version: topology.InstallationTokenDocumentVersion, Owner: "acme", Endpoint: fixture.URL,
		Publisher: "courier-app[bot]",
		Entries: []topology.InstallationTokenEntry{{
			Repository: "acme/widgets", Token: "write-token", ExpiresAt: time.Now().Add(time.Hour),
			ReadToken: "read-token", ReadExpiresAt: time.Now().Add(time.Hour),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "runs", Name: topology.CredentialsSecretName("run")},
		Data:       map[string][]byte{topology.CredKeyInstallationToken: document},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	source, err := broker.NewSecretInstallationTokenSource(client, "runs", topology.CredentialsSecretName("run"),
		topology.CredKeyInstallationToken, "acme", fixture.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := &brokerEnv{providerName: "primary", providerType: "github", providerEndpt: fixture.URL, providerHTTPClient: fixture.Client()}
	policyDocument := &topology.BrokerPolicyDocument{
		Provider:          forge.Projection{Name: "primary", Type: "github", Endpoint: fixture.URL},
		PublicationPolicy: &courierv1alpha1.PublicationPolicy{BaseRepo: "acme/widgets", WorkRepo: "acme/widgets"},
		InstallationToken: &topology.InstallationTokenSecretRef{SecretKey: topology.CredKeyInstallationToken},
	}
	policy := broker.Policy{Provider: "primary", BaseRepo: "acme/widgets", WorkRepo: "acme/widgets", BaseRef: "main", WorkRef: "contribute/x"}
	wiring, err := assembleForge(context.Background(), env, policyDocument, true, source, source.ReadProfile(), []string{"acme/widgets"}, policy)
	if err != nil {
		t.Fatalf("assembleForge: %v", err)
	}

	if _, err := wiring.reader.WorkItem(context.Background(), "acme/widgets", "5"); err != nil {
		t.Fatalf("model-facing read: %v", err)
	}
	issuesKey := http.MethodGet + " /repos/acme/widgets/issues/5"
	mu.Lock()
	readAuth := auth[issuesKey]
	mu.Unlock()
	if readAuth != "Bearer read-token" {
		t.Fatalf("model-facing read authorization = %q, want the read-scoped profile", readAuth)
	}

	base, err := wiring.provider.ResolveRepository(context.Background(), policy.BaseRepo)
	if err != nil {
		t.Fatal(err)
	}
	publication, err := broker.NewForgeAdapter(policy, wiring.provider, wiring.provider, base, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.WorkItem(context.Background(), "acme/widgets", "5"); err != nil {
		t.Fatalf("publication read: %v", err)
	}
	if _, err := wiring.provider.CreatePullRequest(context.Background(), forge.CreatePullRequestInput{
		Repo: "acme/widgets", Head: "acme/widgets:contribute/x", Base: "main", Title: "t",
	}); err != nil {
		t.Fatalf("publication write: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if writeAuth := auth[issuesKey]; writeAuth != "Bearer write-token" {
		t.Fatalf("publication read authorization = %q, want the write-capable profile", writeAuth)
	}
	if auth[http.MethodPost+" /repos/acme/widgets/pulls"] != "Bearer write-token" {
		t.Fatalf("publication write authorization = %q, want the write-capable profile", auth[http.MethodPost+" /repos/acme/widgets/pulls"])
	}
}

// The broker's installation credential cannot authenticate the account
// endpoint, so the publisher identity it publishes under comes from the
// document the operator resolved it into — never from an account lookup.
func TestAppModeProviderNamesItsPublisherFromTheCredentialDocument(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":7,"full_name":"acme/widgets","default_branch":"main","owner":{"login":"acme"}}`)
	}))
	defer fixture.Close()

	document, err := json.Marshal(topology.InstallationTokenDocument{
		Version: topology.InstallationTokenDocumentVersion, Owner: "acme", Endpoint: fixture.URL,
		Publisher: "courier-app[bot]",
		Entries: []topology.InstallationTokenEntry{{
			Repository: "acme/widgets", Token: "write-token", ExpiresAt: time.Now().Add(time.Hour),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "runs", Name: topology.CredentialsSecretName("run")},
		Data:       map[string][]byte{topology.CredKeyInstallationToken: document},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	source, err := broker.NewSecretInstallationTokenSource(client, "runs", topology.CredentialsSecretName("run"),
		topology.CredKeyInstallationToken, "acme", fixture.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	env := &brokerEnv{providerName: "primary", providerType: "github", providerEndpt: fixture.URL, providerHTTPClient: fixture.Client()}
	policyDocument := &topology.BrokerPolicyDocument{
		Provider:          forge.Projection{Name: "primary", Type: "github", Endpoint: fixture.URL},
		PublicationPolicy: &courierv1alpha1.PublicationPolicy{BaseRepo: "acme/widgets", WorkRepo: "acme/widgets"},
		InstallationToken: &topology.InstallationTokenSecretRef{SecretKey: topology.CredKeyInstallationToken},
	}
	policy := broker.Policy{Provider: "primary", BaseRepo: "acme/widgets", WorkRepo: "acme/widgets", BaseRef: "main", WorkRef: "contribute/x"}
	wiring, err := assembleForge(context.Background(), env, policyDocument, true, source, source.ReadProfile(), []string{"acme/widgets"}, policy)
	if err != nil {
		t.Fatalf("assembleForge: %v", err)
	}
	resolver, ok := wiring.provider.(forge.PublisherResolver)
	if !ok {
		t.Fatal("the App-mode provider does not resolve its publisher")
	}
	login, err := resolver.AuthenticatedPublisher(context.Background())
	if err != nil || login != "courier-app[bot]" {
		t.Fatalf("AuthenticatedPublisher() = %q, %v; want the document's publisher", login, err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, path := range paths {
		if path == "/user" {
			t.Fatalf("the broker asked the account endpoint for its identity: %v", paths)
		}
	}
}
