package source_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/source"
	"github.com/misospace/courier/internal/source/dispatch"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// TestRunnerFallbackQueuesShareLaneCapacity pins the concurrency half of the
// fallback-queue contract: every queue of one binding is gated by the same
// LaneProfile capacity check. A full lane polls no queue at all, a free slot
// starts at the primary queue and uses the fallback only after an explicit
// idle answer, and the materialized run reserves the slot so the next poll
// polls nothing again.
func TestRunnerFallbackQueuesShareLaneCapacity(t *testing.T) {
	lane := &courierv1alpha1.LaneProfile{
		ObjectMeta: metav1.ObjectMeta{Namespace: "courier", Name: "minimax"},
		Spec:       courierv1alpha1.LaneProfileSpec{Concurrency: 1},
	}
	active := &courierv1alpha1.CoderRun{
		ObjectMeta: metav1.ObjectMeta{Name: "active", Namespace: "courier"},
		Spec: courierv1alpha1.CoderRunSpec{
			Source: "dispatch", WorkItemID: "active-work", Mode: courierv1alpha1.ModeResolveIssue,
			Repo: "acme/widgets", Ref: 1, Lane: "minimax",
		},
		Status: courierv1alpha1.CoderRunStatus{Phase: courierv1alpha1.PhaseRunning},
	}

	var mu sync.Mutex
	var polls []string
	var inFlight, maxInFlight int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/agents/courier-cloud/next-task" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		current := atomic.AddInt32(&inFlight, 1)
		for {
			previous := atomic.LoadInt32(&maxInFlight)
			if current <= previous || atomic.CompareAndSwapInt32(&maxInFlight, previous, current) {
				break
			}
		}
		defer atomic.AddInt32(&inFlight, -1)
		time.Sleep(5 * time.Millisecond)

		queue := r.URL.Query().Get("lane")
		mu.Lock()
		polls = append(polls, queue)
		mu.Unlock()
		if queue == "frontier" {
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "idle", "shouldRun": false})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "implement", "shouldRun": true,
			"issue": map[string]any{"id": "issue-42", "repoFullName": "acme/widgets", "number": 42},
		})
	}))
	defer server.Close()

	httpClient, err := dispatch.NewClientWithLanes(server.URL, "courier-cloud", "frontier", []string{"local"}, "token", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := courierv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lane, active).Build()
	runner := source.NewRunner(kubeClient, dispatch.New(httpClient), source.RunnerConfig{
		Source: "dispatch", SourceAgent: "courier-cloud", LaneProfile: "minimax", Namespace: "courier",
	})

	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(polls) != 0 {
		t.Fatalf("polls while the lane was full = %#v, want none", polls)
	}
	mu.Unlock()

	active.Status.Phase = courierv1alpha1.PhaseVerifying
	if err := kubeClient.Update(context.Background(), active); err != nil {
		t.Fatal(err)
	}
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	gotPolls := append([]string(nil), polls...)
	mu.Unlock()
	if !reflect.DeepEqual(gotPolls, []string{"frontier", "local"}) {
		t.Fatalf("polls after a slot freed = %#v, want [frontier local]", gotPolls)
	}
	if got := atomic.LoadInt32(&maxInFlight); got != 1 {
		t.Fatalf("max in-flight next-task requests = %d, want 1 (queues are polled one at a time)", got)
	}

	var runs courierv1alpha1.CoderRunList
	if err := kubeClient.List(context.Background(), &runs, client.InNamespace("courier")); err != nil {
		t.Fatal(err)
	}
	var materialized *courierv1alpha1.CoderRun
	for i := range runs.Items {
		if runs.Items[i].Name != active.Name {
			materialized = &runs.Items[i]
		}
	}
	if materialized == nil {
		t.Fatal("fallback work was not materialized")
	}
	if materialized.Spec.SourceAgent != "courier-cloud" {
		t.Fatalf("materialized source agent = %q, want courier-cloud", materialized.Spec.SourceAgent)
	}
	descriptor, err := decodeDescriptor(t, materialized.Spec.WorkItemID)
	if err != nil {
		t.Fatal(err)
	}
	if descriptor.QueueLane != "local" || descriptor.AgentName != "courier-cloud" {
		t.Fatalf("descriptor = %#v, want the fallback queue and agent preserved", descriptor)
	}

	// The new Pending run now reserves the only slot, so the next poll must
	// not contact either queue.
	if err := runner.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(polls) != 2 {
		t.Fatalf("polls after the new run reserved the slot = %#v, want still 2", polls)
	}
}

type fallbackWorkDescriptor struct {
	QueueLane string `json:"queueLane"`
	AgentName string `json:"agentName"`
}

func decodeDescriptor(t *testing.T, id string) (fallbackWorkDescriptor, error) {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(id)
	if err != nil {
		return fallbackWorkDescriptor{}, err
	}
	var d fallbackWorkDescriptor
	if err := json.Unmarshal(raw, &d); err != nil {
		return fallbackWorkDescriptor{}, err
	}
	return d, nil
}
