package operatorapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
)

const testToken = "test-bearer-token"

// sink is a logr.LogSink that records every audit line so tests can assert the
// actor/action/request identity is logged and the token never is.
type sink struct {
	mu      sync.Mutex
	entries []map[string]any
}

func (s *sink) Init(logr.RuntimeInfo)                  {}
func (s *sink) Enabled(int) bool                       { return true }
func (s *sink) Info(_ int, msg string, kv ...any)      { s.record(msg, kv...) }
func (s *sink) Error(err error, msg string, kv ...any) { s.record(msg, append(kv, "_err", err)...) }
func (s *sink) WithValues(...any) logr.LogSink         { return s }
func (s *sink) WithName(string) logr.LogSink           { return s }

func (s *sink) record(msg string, kv ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]any{"_msg": msg}
	for i := 0; i+1 < len(kv); i += 2 {
		m[fmt.Sprint(kv[i])] = kv[i+1]
	}
	s.entries = append(s.entries, m)
}

func (s *sink) all() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]map[string]any, len(s.entries))
	copy(out, s.entries)
	return out
}

type serverOpts struct {
	owned     []string
	defNS     string
	intercept *interceptor.Funcs
}

func newTestServer(t *testing.T, objs []ctrlclient.Object, opts serverOpts) (*Server, *sink, ctrlclient.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	base := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	var c ctrlclient.Client = base
	if opts.intercept != nil {
		c = interceptor.NewClient(base, *opts.intercept)
	}
	lg := &sink{}
	srv, err := New(Config{
		Client:           c,
		Token:            testToken,
		Bind:             ":0",
		DefaultNamespace: opts.defNS,
		OwnedNamespaces:  opts.owned,
		Logger:           logr.New(lg),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return srv, lg, c
}

// post issues a POST to the server handler directly (no listener needed).
func post(t *testing.T, srv *Server, path, body, token, contentType string) *httptest.ResponseRecorder {
	t.Helper()
	if contentType == "" {
		contentType = "application/json"
	}
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func run(name, ns string, phase courierv1alpha1.Phase, annotations map[string]string) *courierv1alpha1.CoderRun {
	return &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Annotations: annotations},
		Status:     courierv1alpha1.CoderRunStatus{Phase: phase},
	}
}

func annotationOf(t *testing.T, c ctrlclient.Client, ns, name, key string) (string, bool) {
	t.Helper()
	var got courierv1alpha1.CoderRun
	if err := c.Get(context.Background(), ctrlclient.ObjectKey{Namespace: ns, Name: name}, &got); err != nil {
		t.Fatalf("get after: %v", err)
	}
	v, ok := got.Annotations[key]
	return v, ok
}

func bodyResult(t *testing.T, rec *httptest.ResponseRecorder) ActionResult {
	t.Helper()
	var got ActionResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return got
}

// deRisk: the optimistic merge patch persists exactly one annotation through the
// fake client, so the accepted-path assertions below are real.
func TestAcceptedRetryWritesAnnotation(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseFailed, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{owned: []string{"team-a"}, defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/r1/retry", `{"requestId":"req-1"}`, testToken, "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body %s)", rec.Code, rec.Body.String())
	}
	got := bodyResult(t, rec)
	if got.Result != resultRequested || got.Action != actionRetry {
		t.Fatalf("result = %+v, want requested/retry", got)
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.RetryAnnotation); v != "req-1" {
		t.Fatalf("retry annotation = %q, want req-1", v)
	}
}

func TestAcceptedSoftStopWritesAnnotation(t *testing.T) {
	r := run("r1", "team-a", courierv1alpha1.PhaseRunning, nil)
	srv, _, c := newTestServer(t, []ctrlclient.Object{r}, serverOpts{owned: []string{"team-a"}, defNS: "team-a"})
	rec := post(t, srv, "/v1/runs/r1/soft-stop", `{"requestId":"ss-1"}`, testToken, "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body %s)", rec.Code, rec.Body.String())
	}
	if v, _ := annotationOf(t, c, "team-a", "r1", courierv1alpha1.SoftStopAnnotation); v != "ss-1" {
		t.Fatalf("soft-stop annotation = %q, want ss-1", v)
	}
}
