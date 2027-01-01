package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	courierv1alpha1 "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/bootstrap"
	"github.com/misospace/courier/internal/controller"
	"github.com/misospace/courier/internal/forge"
	couriergithub "github.com/misospace/courier/internal/github"
	"github.com/misospace/courier/internal/skills"
	"github.com/misospace/courier/internal/source/adhoc"
	"github.com/misospace/courier/internal/source/cron"
	"github.com/misospace/courier/internal/source/dispatch"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"
)

type observerWithHeadResolver struct{}

func (observerWithHeadResolver) Observe(context.Context, string, controller.HeadRef) (controller.PRObservation, error) {
	return controller.PRObservation{}, nil
}

func (observerWithHeadResolver) ResolveHead(context.Context, *courierv1alpha1.CoderRun) (controller.HeadRef, error) {
	return controller.HeadRef{Repo: "acme/demo", Branch: "feature/existing"}, nil
}

func TestDispatchPRStateCheckerRequiresGitHubObserver(t *testing.T) {
	if _, err := dispatchPRStateChecker(nil); !errors.Is(err, dispatch.ErrPRStateCheckerNeeded) {
		t.Fatalf("dispatchPRStateChecker() error = %v, want checker-required", err)
	}
}

func TestExistingPRHeadResolver(t *testing.T) {
	observer := observerWithHeadResolver{}
	if got := existingPRHeadResolver(observer); got == nil {
		t.Fatal("existingPRHeadResolver() returned nil for a compatible observer")
	}
	if got := existingPRHeadResolver(nil); got != nil {
		t.Fatal("existingPRHeadResolver(nil) returned a resolver")
	}
}

func TestObserverDisabled(t *testing.T) {
	if !observerDisabled(nil) {
		t.Fatal("observerDisabled(nil) = false, want disabled")
	}
	if observerDisabled(observerWithHeadResolver{}) {
		t.Fatal("observerDisabled() = true for an enabled non-GitHub observer")
	}
	if !observerDisabled((*couriergithub.Observer)(nil)) {
		t.Fatal("observerDisabled() = false for a typed-nil GitHub observer")
	}
	if !observerDisabled(couriergithub.Observer{}) {
		t.Fatal("observerDisabled() = false for a clientless GitHub observer")
	}
	client, err := couriergithub.New("test-token")
	if err != nil {
		t.Fatalf("build GitHub client: %v", err)
	}
	if observerDisabled(couriergithub.Observer{Client: client}) {
		t.Fatal("observerDisabled() = true for a wired GitHub observer")
	}
}

func TestPullRequestReaderWiresForgeCapability(t *testing.T) {
	if got := pullRequestReader(nil); got != nil {
		t.Fatal("pullRequestReader(nil) returned a reader")
	}
	if got := pullRequestReader(observerWithHeadResolver{}); got != nil {
		t.Fatal("pullRequestReader() returned a reader for a non-GitHub observer")
	}
	client, err := couriergithub.New("test-token")
	if err != nil {
		t.Fatalf("build GitHub client: %v", err)
	}
	reader := pullRequestReader(couriergithub.Observer{Client: client})
	if reader == nil {
		t.Fatal("pullRequestReader() returned nil for the GitHub observer")
	}
	if availability := reader.Capabilities().Available(forge.CapabilityReadPullRequest); !availability.Available {
		t.Fatalf("read-pull-request capability = %#v, want available for the wired reader", availability)
	}
}

func TestResolveDispatchBindings(t *testing.T) {
	tests := []struct {
		name      string
		queueLane string
		lane      string
		repeated  []string
		want      []dispatchBinding
		wantErr   bool
	}{
		{
			name:      "shorthand only",
			queueLane: "queue-a",
			lane:      "lane-a",
			want:      []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier"}},
		},
		{
			name:     "single repeated binding preserves bare identity",
			repeated: []string{"queue-a:lane-a"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier"}},
		},
		{
			name:     "repeated only",
			repeated: []string{"queue-a:lane-a", "queue-b:lane-b"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-queue-a", sourceAgent: "courier-queue-a"}, {queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"}},
		},
		{
			name:      "shorthand and repeated mix rejected",
			queueLane: "queue-a",
			lane:      "lane-a",
			repeated:  []string{"queue-b:lane-b"},
			wantErr:   true,
		},
		{
			name:      "queue lane only rejected",
			queueLane: "queue-a",
			wantErr:   true,
		},
		{
			name:    "lane profile only rejected",
			lane:    "lane-a",
			wantErr: true,
		},
		{
			name:     "repeated without colon rejected",
			repeated: []string{"queue-a"},
			wantErr:  true,
		},
		{
			name:     "repeated empty half rejected",
			repeated: []string{"queue-a:"},
			wantErr:  true,
		},
		{
			name:     "duplicate queue with explicit agents accepted",
			repeated: []string{"queue-a:lane-a:courier-local", "queue-a:lane-b:courier-cloud"},
			want: []dispatchBinding{
				{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-local", sourceAgent: "courier-local"},
				{queueLane: "queue-a", laneProfile: "lane-b", agentName: "courier-cloud", sourceAgent: "courier-cloud"},
			},
		},
		{
			name:     "duplicate identity rejected",
			repeated: []string{"queue-a:lane-a:worker", "queue-b:lane-b:worker"},
			wantErr:  true,
		},
		{
			name:     "duplicate lane profile accepted",
			repeated: []string{"queue-a:lane-x", "queue-b:lane-x"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-x", agentName: "courier-queue-a", sourceAgent: "courier-queue-a"}, {queueLane: "queue-b", laneProfile: "lane-x", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"}},
		},
		{
			name:     "two shared queue bindings and explicit third identity",
			repeated: []string{"local:local:courier-local", "local:minimax:courier-cloud", "escalated:frontier:courier-frontier"},
			want: []dispatchBinding{
				{queueLane: "local", laneProfile: "local", agentName: "courier-local", sourceAgent: "courier-local"},
				{queueLane: "local", laneProfile: "minimax", agentName: "courier-cloud", sourceAgent: "courier-cloud"},
				{queueLane: "escalated", laneProfile: "frontier", agentName: "courier-frontier", sourceAgent: "courier-frontier"},
			},
		},
		{
			// Multi-binding derivation preserves the established distinct identity
			// default; explicit third segments can instead share a queue safely.
			name:     "multi-binding derives per-binding agent name",
			repeated: []string{"local:local", "minimax:minimax", "escalated:frontier"},
			want: []dispatchBinding{
				{queueLane: "local", laneProfile: "local", agentName: "courier-local", sourceAgent: "courier-local"},
				{queueLane: "minimax", laneProfile: "minimax", agentName: "courier-minimax", sourceAgent: "courier-minimax"},
				{queueLane: "escalated", laneProfile: "frontier", agentName: "courier-escalated", sourceAgent: "courier-escalated"},
			},
		},
		{
			name:     "whitespace trimmed",
			repeated: []string{" queue-a : lane-a "},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier"}},
		},
		{
			name:     "repeated whitespace-only rejected",
			repeated: []string{" "},
			wantErr:  true,
		},
		{
			// A fourth segment names the binding's fallback queue lanes, so
			// the segment count that was an error is now a valid binding; the
			// shape this case pins is a segment count beyond that.
			name:     "too many segments rejected",
			repeated: []string{"queue-a:lane:a:b:c"},
			wantErr:  true,
		},
		{
			name:      "whitespace-only shorthand rejected",
			queueLane: " ",
			wantErr:   true,
		},
		{
			name: "all empty",
			want: []dispatchBinding{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := resolveDispatchBindings("courier", test.queueLane, test.lane, test.repeated)
			if test.wantErr {
				if err == nil {
					t.Fatalf("resolveDispatchBindings() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveDispatchBindings() error = %v", err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("resolveDispatchBindings() = %#v, want %#v", got, test.want)
			}
		})
	}
}

// TestResolveDispatchBindingsBoundsTheBareConnectorIdentity pins the bound on
// the one connector identity Dispatch adapters share on purpose. The manager
// registers a legacy bare adapter for retained runs, and a binding with no
// source agent registers under the same bare "dispatch" identity because both
// talk to the same Dispatch agent. That sharing is only sound while at most
// one binding carries the bare identity: two adapters under one identity
// would merge independent connectors' series.
//
// The table is a characterisation of today's binding derivation, read
// through the invariant: the count of bindings that carry no source agent.
func TestResolveDispatchBindingsBoundsTheBareConnectorIdentity(t *testing.T) {
	const baseAgent = "courier"
	tests := []struct {
		name      string
		queueLane string
		lane      string
		repeated  []string
		wantBare  int
	}{
		{
			name:      "shorthand keeps the bare identity",
			queueLane: "queue-a",
			lane:      "lane-a",
			wantBare:  1,
		},
		{
			name:     "single repeated binding keeps the bare identity",
			repeated: []string{"queue-a:lane-a"},
			wantBare: 1,
		},
		{
			name:     "repeated bindings derive one identity each",
			repeated: []string{"queue-a:lane-a", "queue-b:lane-b"},
			wantBare: 0,
		},
		{
			name:     "explicit agent identities keep the bare identity free",
			repeated: []string{"queue-a:lane-a:agent-a", "queue-b:lane-b:agent-b"},
			wantBare: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bindings, err := resolveDispatchBindings(baseAgent, test.queueLane, test.lane, test.repeated)
			if err != nil {
				t.Fatalf("resolveDispatchBindings() error = %v", err)
			}
			bare := 0
			for _, binding := range bindings {
				if binding.sourceAgent != "" {
					continue
				}
				bare++
				// The bare identity is one Dispatch agent's identity, so the
				// binding must use the same agent name the legacy client uses.
				if binding.agentName != baseAgent {
					t.Fatalf("bare binding agent name = %q, want the base agent name %q", binding.agentName, baseAgent)
				}
			}
			if bare != test.wantBare {
				t.Fatalf("bindings sharing the bare identity = %d, want %d", bare, test.wantBare)
			}
			if bare > 1 {
				t.Fatalf("%d bindings share the bare connector identity, want at most 1", bare)
			}
		})
	}
}

// TestDispatchOwnershipBindings pins the ownership map the binding clients
// receive (#761): each configured binding's Dispatch agent name maps to its
// configured Dispatch queue lane, and that resolved map is the only
// ownership authority for PR repair.
func TestDispatchOwnershipBindings(t *testing.T) {
	bindings := []dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier"},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"},
	}
	got := dispatchOwnershipBindings(bindings)
	want := map[string]string{"courier": "queue-a", "courier-queue-b": "queue-b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dispatchOwnershipBindings() = %#v, want %#v", got, want)
	}
	if empty := dispatchOwnershipBindings(nil); empty == nil || len(empty) != 0 {
		t.Fatalf("dispatchOwnershipBindings(nil) = %#v, want an empty map", empty)
	}
}

// TestDispatchBindingLane pins the lane the bare Dispatch connector carries:
// the lane of the binding that owns its Dispatch agent identity, and no lane
// at all when that agent owns no binding — a bare agent that is not a
// configured binding authorizes no PR repair (#761).
func TestDispatchBindingLane(t *testing.T) {
	bindings := dispatchOwnershipBindings([]dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier"},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"},
	})
	if got := dispatchBindingLane(bindings, "courier"); got != "queue-a" {
		t.Fatalf("dispatchBindingLane(courier) = %q, want queue-a", got)
	}
	if got := dispatchBindingLane(bindings, " courier-queue-b"); got != "queue-b" {
		t.Fatalf("dispatchBindingLane(courier-queue-b) = %q, want queue-b", got)
	}
	if got := dispatchBindingLane(bindings, "other-agent"); got != "" {
		t.Fatalf("dispatchBindingLane(other-agent) = %q, want no lane", got)
	}
}

// TestResolveDispatchBindingsWithFallbacks pins the fallback queue lanes a
// binding polls after its own queue lane: the fourth binding segment and the
// --dispatch-fallback-queue-lanes shorthand both name them, in the configured
// order, and neither may name a blank lane, a repeated lane, or the binding's
// own queue lane.
func TestResolveDispatchBindingsWithFallbacks(t *testing.T) {
	tests := []struct {
		name      string
		queueLane string
		lane      string
		fallbacks string
		repeated  []string
		want      []dispatchBinding
		wantErr   string // substring required in the error; empty means no error
	}{
		{
			name:     "fourth segment names one fallback lane",
			repeated: []string{"queue-a:lane-a:courier-a:local"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-a", sourceAgent: "courier-a", fallbackQueueLanes: []string{"local"}}},
		},
		{
			name:     "fourth segment keeps the configured order",
			repeated: []string{"queue-a:lane-a:courier-a:local,remote"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-a", sourceAgent: "courier-a", fallbackQueueLanes: []string{"local", "remote"}}},
		},
		{
			name:     "fourth segment entries are trimmed",
			repeated: []string{" queue-a : lane-a : courier-a : local , remote "},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-a", sourceAgent: "courier-a", fallbackQueueLanes: []string{"local", "remote"}}},
		},
		{
			name:     "three segments declare no fallback lane",
			repeated: []string{"queue-a:lane-a:courier-a"},
			want:     []dispatchBinding{{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-a", sourceAgent: "courier-a"}},
		},
		{
			name:     "empty fourth segment rejected",
			repeated: []string{"queue-a:lane-a:courier-a:"},
			wantErr:  "invalid lane binding",
		},
		{
			name:     "blank fourth segment entry rejected",
			repeated: []string{"queue-a:lane-a:courier-a:local,,remote"},
			wantErr:  "a fallback queue lane must not be blank",
		},
		{
			name:     "fourth segment repeating the queue lane rejected",
			repeated: []string{"queue-a:lane-a:courier-a:queue-a"},
			wantErr:  "repeats the primary queue lane",
		},
		{
			name:     "fourth segment repeating a fallback rejected",
			repeated: []string{"queue-a:lane-a:courier-a:local,local"},
			wantErr:  "configured more than once",
		},
		{
			name:      "shorthand names one fallback lane",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: "local",
			want:      []dispatchBinding{{queueLane: "frontier", laneProfile: "frontier", agentName: "courier", fallbackQueueLanes: []string{"local"}}},
		},
		{
			name:      "shorthand fallback entries are trimmed and ordered",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: " local , remote ",
			want:      []dispatchBinding{{queueLane: "frontier", laneProfile: "frontier", agentName: "courier", fallbackQueueLanes: []string{"local", "remote"}}},
		},
		{
			name:      "shorthand without fallback declares none",
			queueLane: "frontier",
			lane:      "frontier",
			want:      []dispatchBinding{{queueLane: "frontier", laneProfile: "frontier", agentName: "courier"}},
		},
		{
			name:      "shorthand fallback repeating the queue lane rejected",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: "frontier",
			wantErr:   "repeats the primary queue lane",
		},
		{
			name:      "shorthand fallback repeated rejected",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: "local,local",
			wantErr:   "configured more than once",
		},
		{
			name:      "shorthand fallback blank entry rejected",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: "local, ,remote",
			wantErr:   "a fallback queue lane must not be blank",
		},
		{
			name:      "shorthand fallback without the shorthand pair rejected",
			fallbacks: "local",
			wantErr:   "--dispatch-fallback-queue-lanes requires both --dispatch-queue-lane and --dispatch-lane",
		},
		{
			name:      "shorthand fallback with half the shorthand pair rejected",
			queueLane: "frontier",
			fallbacks: "local",
			wantErr:   "both --dispatch-queue-lane and --dispatch-lane are required for a single binding",
		},
		{
			name:      "shorthand fallback cannot be combined with a binding",
			queueLane: "frontier",
			lane:      "frontier",
			fallbacks: "local",
			repeated:  []string{"queue-b:lane-b"},
			wantErr:   "--dispatch-queue-lane/--dispatch-lane cannot be combined with --dispatch-lane-binding",
		},
		{
			name:      "fallback list cannot be combined with a binding",
			fallbacks: "local",
			repeated:  []string{"queue-b:lane-b"},
			wantErr:   "--dispatch-fallback-queue-lanes cannot be combined with --dispatch-lane-binding",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := resolveDispatchBindingsWithFallbacks("courier", test.queueLane, test.lane, test.fallbacks, test.repeated)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("resolveDispatchBindingsWithFallbacks() error = %v, want it to contain %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveDispatchBindingsWithFallbacks() error = %v", err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("resolveDispatchBindingsWithFallbacks() = %#v, want %#v", got, test.want)
			}
		})
	}
}

// TestValidateRebaseFallbackIsolation pins the isolation of a dedicated
// rebase executor: it polls its own queue lane and nothing else, so a
// fallback queue lane on that binding is a startup error. A rebase-capable
// binding keeps its fallbacks — it declares the capability without the
// rebase-only work scope, so it still serves ordinary work.
func TestValidateRebaseFallbackIsolation(t *testing.T) {
	bindings := []dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-queue-a", fallbackQueueLanes: []string{"local"}},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b"},
	}
	if err := validateRebaseFallbackIsolation(bindings, map[string]bool{"courier-queue-b": true}); err != nil {
		t.Fatalf("validateRebaseFallbackIsolation() error = %v, want nil", err)
	}
	err := validateRebaseFallbackIsolation(bindings, map[string]bool{"courier-queue-a": true})
	if err == nil || !strings.Contains(err.Error(), "dedicated rebase executor") {
		t.Fatalf("validateRebaseFallbackIsolation() error = %v, want it to name the dedicated rebase executor", err)
	}
}

// TestDispatchOwnershipQueues pins the ownership map the binding clients
// receive: each configured binding's Dispatch agent name owns its own queue
// lane plus the fallback queue lanes it polls, in the configured order.
func TestDispatchOwnershipQueues(t *testing.T) {
	bindings := []dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier", fallbackQueueLanes: []string{"local", "remote"}},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"},
	}
	got := dispatchOwnershipQueues(bindings)
	want := map[string][]string{"courier": {"queue-a", "local", "remote"}, "courier-queue-b": {"queue-b"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("dispatchOwnershipQueues() = %#v, want %#v", got, want)
	}
	if empty := dispatchOwnershipQueues(nil); empty == nil || len(empty) != 0 {
		t.Fatalf("dispatchOwnershipQueues(nil) = %#v, want an empty map", empty)
	}
}

// TestDispatchBindingQueues pins the queue lanes the bare Dispatch connector
// carries: the lanes of the binding that owns its Dispatch agent identity,
// primary first and fallbacks after it, and no lane at all when that agent
// owns no binding.
func TestDispatchBindingQueues(t *testing.T) {
	ownershipQueues := dispatchOwnershipQueues([]dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier", fallbackQueueLanes: []string{"local"}},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b", sourceAgent: "courier-queue-b"},
	})
	if got := dispatchBindingQueues(ownershipQueues, "courier"); !reflect.DeepEqual(got, []string{"queue-a", "local"}) {
		t.Fatalf("dispatchBindingQueues(courier) = %#v, want [queue-a local]", got)
	}
	if got := dispatchBindingQueues(ownershipQueues, " courier-queue-b"); !reflect.DeepEqual(got, []string{"queue-b"}) {
		t.Fatalf("dispatchBindingQueues(courier-queue-b) = %#v, want [queue-b]", got)
	}
	if got := dispatchBindingQueues(ownershipQueues, "other-agent"); len(got) != 0 {
		t.Fatalf("dispatchBindingQueues(other-agent) = %#v, want no lanes", got)
	}
}

// TestResolveRebaseExecutors pins the resolution of the rebase-executor
// designation (#796). The two silent failure modes are opposite: a
// designation that matches no binding leaves the rebase-only intake contract
// undeclared, so REBASE work runs as ordinary work, and one that matches
// several arms every one of them, so Dispatch refuses ordinary work for the
// whole queue lane. Both must fail startup instead of guessing.
func TestResolveRebaseExecutors(t *testing.T) {
	bindings := []dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-queue-a"},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b"},
		{queueLane: "queue-b", laneProfile: "lane-c", agentName: "courier-queue-b-2"},
	}
	tests := []struct {
		name      string
		lanes     []string
		executors []string
		want      map[string]bool
		wantErr   string // substring required in the error; empty means no error
	}{
		{
			name: "no designation selects nothing",
			want: map[string]bool{},
		},
		{
			name:  "lane resolves to exactly one binding",
			lanes: []string{"queue-a"},
			want:  map[string]bool{"courier-queue-a": true},
		},
		{
			name:    "lane matches no binding",
			lanes:   []string{"queue-missing"},
			wantErr: `--dispatch-rebase-lane "queue-missing" matches no configured binding`,
		},
		{
			name:    "lane matches two bindings",
			lanes:   []string{"queue-b"},
			wantErr: `--dispatch-rebase-lane "queue-b" matches 2 configured bindings (courier-queue-b, courier-queue-b-2)`,
		},
		{
			name:      "executor names a configured binding agent",
			executors: []string{"courier-queue-b-2"},
			want:      map[string]bool{"courier-queue-b-2": true},
		},
		{
			name:      "executor names an unknown agent",
			executors: []string{"courier-missing"},
			wantErr:   `--dispatch-rebase-executor "courier-missing" matches no configured binding agent`,
		},
		{
			name:      "lane and executor cannot be combined",
			lanes:     []string{"queue-a"},
			executors: []string{"courier-queue-b"},
			wantErr:   "--dispatch-rebase-lane and --dispatch-rebase-executor cannot be combined",
		},
		{
			name:  "duplicate lanes collapse to one executor",
			lanes: []string{"queue-a", "queue-a"},
			want:  map[string]bool{"courier-queue-a": true},
		},
		{
			name:      "duplicate executors collapse to one executor",
			executors: []string{"courier-queue-a", "courier-queue-a"},
			want:      map[string]bool{"courier-queue-a": true},
		},
		{
			name:  "lane value is trimmed before it is resolved",
			lanes: []string{" queue-a "},
			want:  map[string]bool{"courier-queue-a": true},
		},
		{
			name:      "executor value is trimmed before it is resolved",
			executors: []string{" courier-queue-a "},
			want:      map[string]bool{"courier-queue-a": true},
		},
		{
			name:    "empty lane value matches no binding",
			lanes:   []string{"  "},
			wantErr: `--dispatch-rebase-lane "" matches no configured binding`,
		},
		{
			name:      "empty executor value matches no binding agent",
			executors: []string{""},
			wantErr:   `--dispatch-rebase-executor "" matches no configured binding agent`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := resolveRebaseExecutors(bindings, test.lanes, test.executors)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("resolveRebaseExecutors() error = %v, want it to contain %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveRebaseExecutors() error = %v", err)
			}
			if got == nil {
				t.Fatalf("resolveRebaseExecutors() = nil, want an empty map")
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("resolveRebaseExecutors() = %#v, want %#v", got, test.want)
			}
		})
	}
}

// TestResolveRebaseCapables pins the resolution of the rebase-capable binding
// designation (#886): a binding that declares the rebase-executor capability
// without the rebase-only work scope. A name that matches no binding leaves
// the capability undeclared, so REBASE work claimed on that lane stays
// undiscovered, and startup must fail rather than run with the designation
// silently unapplied.
func TestResolveRebaseCapables(t *testing.T) {
	bindings := []dispatchBinding{
		{queueLane: "queue-a", laneProfile: "lane-a", agentName: "courier-queue-a"},
		{queueLane: "queue-b", laneProfile: "lane-b", agentName: "courier-queue-b"},
		{queueLane: "queue-b", laneProfile: "lane-c", agentName: "courier-queue-b-2"},
	}
	tests := []struct {
		name     string
		capables []string
		want     map[string]bool
		wantErr  string // substring required in the error; empty means no error
	}{
		{
			name: "no designation selects nothing",
			want: map[string]bool{},
		},
		{
			name:     "capable names a configured binding agent",
			capables: []string{"courier-queue-b-2"},
			want:     map[string]bool{"courier-queue-b-2": true},
		},
		{
			name:     "capable names an unknown agent",
			capables: []string{"courier-missing"},
			wantErr:  `--dispatch-rebase-capable "courier-missing" matches no configured binding agent`,
		},
		{
			name:     "duplicate capables collapse to one binding",
			capables: []string{"courier-queue-a", "courier-queue-a"},
			want:     map[string]bool{"courier-queue-a": true},
		},
		{
			name:     "capable value is trimmed before it is resolved",
			capables: []string{" courier-queue-a "},
			want:     map[string]bool{"courier-queue-a": true},
		},
		{
			name:     "empty capable value matches no binding agent",
			capables: []string{""},
			wantErr:  `--dispatch-rebase-capable "" matches no configured binding agent`,
		},
		{
			name:     "several capables resolve independently",
			capables: []string{"courier-queue-a", "courier-queue-b"},
			want:     map[string]bool{"courier-queue-a": true, "courier-queue-b": true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := resolveRebaseCapables(bindings, test.capables)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("resolveRebaseCapables() error = %v, want it to contain %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveRebaseCapables() error = %v", err)
			}
			if got == nil {
				t.Fatalf("resolveRebaseCapables() = nil, want an empty map")
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("resolveRebaseCapables() = %#v, want %#v", got, test.want)
			}
		})
	}
}

// TestValidateRebaseDesignations pins the startup guard against one agent
// identity declared both rebase-only executor and rebase-capable (#886).
// The executor's rebase-only scope declines ordinary work while the capable
// declaration arms the same identity to keep its ordinary lane, so the
// conflict must fail startup rather than let one declaration silently win.
func TestValidateRebaseDesignations(t *testing.T) {
	tests := []struct {
		name           string
		executors      map[string]bool
		capables       map[string]bool
		wantErrContain string // substring required in the error; empty means no error
	}{
		{
			name:      "neither designation set",
			executors: map[string]bool{},
			capables:  map[string]bool{},
		},
		{
			name:      "executor only",
			executors: map[string]bool{"courier-rebase": true},
			capables:  map[string]bool{},
		},
		{
			name:      "capable only",
			executors: map[string]bool{},
			capables:  map[string]bool{"courier-queue-a": true},
		},
		{
			name:      "disjoint designations on different agents",
			executors: map[string]bool{"courier-rebase": true},
			capables:  map[string]bool{"courier-queue-a": true},
		},
		{
			name:      "one agent declared both ways",
			executors: map[string]bool{"courier-queue-a": true},
			capables:  map[string]bool{"courier-queue-a": true},
			wantErrContain: `agent "courier-queue-a" is declared both --dispatch-rebase-executor` +
				` and --dispatch-rebase-capable`,
		},
		{
			name:      "conflict names the clashing agent among several capables",
			executors: map[string]bool{"courier-rebase": true, "courier-queue-b": true},
			capables:  map[string]bool{"courier-queue-a": true, "courier-queue-b": true},
			wantErrContain: `agent "courier-queue-b" is declared both --dispatch-rebase-executor` +
				` and --dispatch-rebase-capable`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateRebaseDesignations(test.executors, test.capables)
			if test.wantErrContain != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErrContain) {
					t.Fatalf("validateRebaseDesignations() error = %v, want it to contain %q", err, test.wantErrContain)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateRebaseDesignations() error = %v, want none", err)
			}
		})
	}
}

// TestDeclaresRebaseCapability pins the one answer both Dispatch connectors
// read (#796). The bare connector and the binding that owns its identity poll
// the same agent, so an agent that is a rebase executor must declare the
// rebase-only scope on both polls.
func TestDeclaresRebaseCapability(t *testing.T) {
	executors := map[string]bool{"courier-rebase": true}
	tests := []struct {
		name      string
		agentName string
		want      bool
	}{
		{name: "the rebase executor declares the scope", agentName: "courier-rebase", want: true},
		{name: "the bare connector of the rebase executor declares the scope", agentName: " courier-rebase ", want: true},
		{name: "an ordinary agent declares nothing", agentName: "courier-local", want: false},
		{name: "an empty agent name declares nothing", agentName: "", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := declaresRebaseCapability(executors, test.agentName); got != test.want {
				t.Fatalf("declaresRebaseCapability(%q) = %v, want %v", test.agentName, got, test.want)
			}
		})
	}
}

// TestLooksLikeRebaseExecutor pins the drift heuristic that warns about a
// binding that reads like a rebase executor but was not declared as one
// (#796). The heuristic reads whole segments only: a lane or agent whose name
// merely contains "rebase" as part of a longer word is ordinary work.
func TestLooksLikeRebaseExecutor(t *testing.T) {
	tests := []struct {
		name  string
		names []string
		want  bool
	}{
		{name: "hyphenated suffix", names: []string{"courier-rebase"}, want: true},
		{name: "bare name", names: []string{"rebase"}, want: true},
		{name: "numbered suffix", names: []string{"courier-rebase-2"}, want: true},
		{name: "dotted name", names: []string{"courier.rebase"}, want: true},
		{name: "underscored name", names: []string{"courier_rebase"}, want: true},
		{name: "spaced name", names: []string{"courier rebase"}, want: true},
		{name: "uppercase name", names: []string{"REBASE-LANE"}, want: true},
		{name: "ordinary name", names: []string{"courier"}, want: false},
		{name: "longer word", names: []string{"rebasement"}, want: false},
		{name: "prefixed word", names: []string{"rebasex"}, want: false},
		{name: "suffixed word", names: []string{"courier-rebaseish"}, want: false},
		{name: "one of several names matches", names: []string{"courier", "courier-rebase"}, want: true},
		{name: "no names", names: nil, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := looksLikeRebaseExecutor(test.names...); got != test.want {
				t.Fatalf("looksLikeRebaseExecutor(%v) = %v, want %v", test.names, got, test.want)
			}
		})
	}
}

// TestBuildSecureControlRejectsTaintedCredential covers the whole
// pod-exposed Secret set: every flag that injects a Secret into a
// model-controlled coordinator pod taints a registration that references it,
// and the comparison trims both sides so a padded name cannot slip past
// (#638).
func TestBuildSecureControlRejectsTaintedCredential(t *testing.T) {
	for _, test := range []struct {
		name         string
		registration string
		legacyGit    string
		legacyAPI    string
		executorEnv  string
		wantFlag     string
	}{
		{
			name:         "legacy git credential Secret",
			registration: "courier-github",
			legacyGit:    "courier-github",
			wantFlag:     "--git-credential-secret",
		},
		{
			name:         "legacy GitHub API credential Secret",
			registration: "courier-github-api",
			legacyAPI:    "courier-github-api",
			wantFlag:     "--github-credential-secret",
		},
		{
			name:         "executor environment Secret",
			registration: "courier-model-env",
			executorEnv:  "courier-model-env",
			wantFlag:     "--executor-environment-secret",
		},
		{
			name:         "padded registration Secret name",
			registration: "  courier-github  ",
			legacyGit:    "courier-github",
			wantFlag:     "--git-credential-secret",
		},
		{
			name:         "padded flag value",
			registration: "courier-github",
			legacyGit:    "courier-github ",
			wantFlag:     "--git-credential-secret",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			registryFile := filepath.Join(t.TempDir(), "providers.json")
			providers := fmt.Sprintf(`{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":%q,"key":"token"}},"serves":["*"]}]}`, test.registration)
			if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := buildSecureControl(secureConfig{
				providersFile:     registryFile,
				runNamespace:      "runs",
				harnessImage:      "harness:test",
				probeImage:        "busybox:test",
				legacyGitSecret:   test.legacyGit,
				legacyAPISecret:   test.legacyAPI,
				executorEnvSecret: test.executorEnv,
				observer:          observerWithHeadResolver{},
				operatorNS:        "courier-system",
			})
			if err == nil || !strings.Contains(err.Error(), "tainted") {
				t.Fatalf("a registration referencing a pod-exposed Secret must fail startup, got %v", err)
			}
			if !strings.Contains(err.Error(), test.wantFlag) {
				t.Fatalf("the taint error must name the exposing flag %q, got %v", test.wantFlag, err)
			}
		})
	}
}

func TestBuildSecureControlAcceptsObserverWithoutDuplicateAppIsolationCheck(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	observerClient, err := couriergithub.NewClient("https://api.github.com/", "token")
	if err != nil {
		t.Fatal(err)
	}
	_, err = buildSecureControl(secureConfig{
		providersFile:     registryFile,
		runNamespace:      "runs",
		harnessImage:      "harness:test",
		probeImage:        "probe:test",
		observer:          couriergithub.Observer{Client: observerClient},
		observerSecret:    "app-key",
		restConfig:        &rest.Config{Host: "https://kubernetes.default.svc"},
		legacyGitSecret:   "app-key",
		legacyAPISecret:   "app-key",
		executorEnvSecret: "app-key",
		gatewayKeySecret:  "app-key",
		operatorNS:        "courier-system",
	})
	if err == nil || !strings.Contains(err.Error(), "observer credential Secret") {
		t.Fatalf("static observer identity must remain isolated, got %v", err)
	}
}

func TestBuildSecureControlAcceptsInstallationBoundObserver(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	appClient, err := couriergithub.NewInstallationClient(couriergithub.InstallationAuth{AppID: 1, InstallationID: 2, Owner: "acme", PrivateKey: privateKey, Endpoint: "https://api.github.com/"})
	if err != nil {
		t.Fatal(err)
	}
	control, err := buildSecureControl(secureConfig{
		providersFile: registryFile,
		runNamespace:  "runs",
		harnessImage:  "harness:test",
		probeImage:    "probe:test",
		observer:      couriergithub.Observer{Client: appClient},
		restConfig:    &rest.Config{Host: "https://kubernetes.default.svc"},
	})
	if err != nil {
		t.Fatalf("GitHub App observer should satisfy secure admission identity: %v", err)
	}
	if control == nil {
		t.Fatal("buildSecureControl returned nil control")
	}
}

func TestBuildSecureControlRequiresObserverCredential(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := buildSecureControl(secureConfig{
		providersFile: registryFile,
		runNamespace:  "runs",
	}); err == nil || !strings.Contains(err.Error(), "observer") {
		t.Fatalf("secure mode without an admission-read identity must fail startup, got %v", err)
	}
}

func TestValidateGitHubAppSecretIsolation(t *testing.T) {
	registry, err := forge.Load([]byte(`{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"broker-secret","key":"token"}},"serves":["*"]}]}`), "github")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name      string
		configure func() error
	}{
		{name: "git pod secret", configure: func() error {
			return validateGitHubAppSecretIsolation(couriergithub.InstallationAuth{PrivateKeySecret: "app-key"}, "", "", "app-key", "", "", "", "", "", "", registry, "courier-system")
		}},
		{name: "broker reference", configure: func() error {
			return validateGitHubAppSecretIsolation(couriergithub.InstallationAuth{PrivateKeySecret: "broker-secret"}, "", "", "", "", "", "", "", "", "", registry, "courier-system")
		}},
		{name: "commenter secret", configure: func() error {
			return validateGitHubAppSecretIsolation(couriergithub.InstallationAuth{PrivateKeySecret: "app-key"}, "", "", "", "", "", "app-key", "", "", "", registry, "courier-system")
		}},
		{name: "legacy API secret", configure: func() error {
			return validateGitHubAppSecretIsolation(couriergithub.InstallationAuth{PrivateKeySecret: "app-key"}, "", "app-key", "", "", "", "", "", "", "", registry, "courier-system")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.configure(); err == nil {
				t.Fatal("overlapping Secret accepted")
			}
		})
	}
	if err := validateGitHubAppSecretIsolation(couriergithub.InstallationAuth{PrivateKeySecret: "app-key"}, "", "api-secret", "git-secret", "env-secret", "gateway-secret", "comment-secret", "evidence-secret", "admission-secret", "read-secret", registry, "courier-system"); err != nil {
		t.Fatalf("isolated App Secret rejected: %v", err)
	}
}

func TestResolveOperatorForgeCredential(t *testing.T) {
	tests := []struct {
		name           string
		observerSecret string
		observerKey    string
		githubSecret   string
		githubKey      string
		gitSecret      string
		gitKey         string
		wantSecret     string
		wantKey        string
		wantErr        bool
	}{
		{
			name:           "observer seam wins over legacy flags",
			observerSecret: "forge-creds",
			observerKey:    "api",
			githubSecret:   "courier-github-api",
			githubKey:      "token",
			gitSecret:      "courier-github",
			gitKey:         "git-token",
			wantSecret:     "forge-creds",
			wantKey:        "api",
		},
		{
			name:           "observer secret without key falls through the token-key chain",
			observerSecret: "forge-creds",
			githubKey:      "token",
			wantSecret:     "forge-creds",
			wantKey:        "token",
		},
		{
			name:         "no observer seam keeps the legacy API fallback",
			githubSecret: "courier-github-api",
			gitSecret:    "courier-github",
			wantSecret:   "courier-github-api",
		},
		{
			name:       "no observer or API secret falls back to the git secret",
			gitSecret:  "courier-github",
			gitKey:     "git-token",
			wantSecret: "courier-github",
			wantKey:    "git-token",
		},
		{
			name: "nothing configured stays empty",
		},
		{
			name:         "observer key without observer secret is rejected",
			observerKey:  "api",
			githubSecret: "courier-github-api",
			githubKey:    "token",
			gitSecret:    "courier-github",
			wantErr:      true,
		},
		{
			name:           "whitespace-only seam falls through",
			observerSecret: "  ",
			gitSecret:      "courier-github",
			wantSecret:     "courier-github",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			secret, key, err := resolveOperatorForgeCredential(test.observerSecret, test.observerKey, test.githubSecret, test.githubKey, test.gitSecret, test.gitKey)
			if test.wantErr {
				if err == nil {
					t.Fatal("an observer key without an observer secret must fail startup")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveOperatorForgeCredential: %v", err)
			}
			if secret != test.wantSecret || key != test.wantKey {
				t.Fatalf("resolveOperatorForgeCredential() = (%q, %q), want (%q, %q)", secret, key, test.wantSecret, test.wantKey)
			}
		})
	}
}

// TestResolveWorkItemCommentCredential pins the #727 validation: the comment
// identity has no fallback chain — empty disables the announcement, and a key
// without its Secret is a startup error rather than a runtime surprise.
func TestResolveWorkItemCommentCredential(t *testing.T) {
	tests := []struct {
		name    string
		secret  string
		key     string
		wantErr bool
	}{
		{name: "both empty disables the announcement", secret: "", key: ""},
		{name: "secret only", secret: "comment-identity", key: ""},
		{name: "secret and key", secret: "comment-identity", key: "comment-token"},
		{name: "key without secret is a startup error", secret: "", key: "comment-token", wantErr: true},
		{name: "whitespace-only secret with a key is a startup error", secret: "   ", key: "comment-token", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := resolveWorkItemCommentCredential(test.secret, test.key)
			if (err != nil) != test.wantErr {
				t.Fatalf("resolveWorkItemCommentCredential(%q, %q) error = %v, wantErr %v", test.secret, test.key, err, test.wantErr)
			}
			if test.wantErr && err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

// TestResolveGlobalTrustBinding pins the #1180 global trust posture startup
// binding validation: a deployment that loaded a registry binds only to one
// of its loaded registrations whose serves patterns can reach the owner
// scope, and a registry-less (legacy) deployment binds only to the legacy
// registration its own single endpoint is served under. Every other binding
// is a startup error, so the posture never runs as one whose intended
// approvals cannot settle.
func TestResolveGlobalTrustBinding(t *testing.T) {
	registry, err := forge.Load([]byte(`{"providers":[`+
		`{"name":"primary","type":"github","endpoint":"https://primary.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/*"]},`+
		`{"name":"mirror","type":"github","endpoint":"https://mirror.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["zeke/*"]}`+
		`]}`), "github")
	if err != nil {
		t.Fatalf("forge.Load: %v", err)
	}
	tests := []struct {
		name         string
		registry     *forge.Registry
		owner        string
		registration string
		wantErr      bool
	}{
		{name: "a registry-less deployment binds to the legacy registration", registry: nil, owner: "acme", registration: forge.LegacyRegistration},
		{name: "a registry-less deployment rejects any other registration", registry: nil, owner: "acme", registration: "github", wantErr: true},
		{name: "a registry-less deployment rejects the empty registration", registry: nil, owner: "acme", registration: "", wantErr: true},
		{name: "a loaded registration that can reach the owner scope binds", registry: registry, owner: "acme", registration: "primary"},
		{name: "a loaded registration that cannot reach the owner scope is rejected", registry: registry, owner: "acme", registration: "mirror", wantErr: true},
		{name: "a registration that is not in the registry is rejected", registry: registry, owner: "acme", registration: "missing", wantErr: true},
		{name: "the legacy registration is not a registry registration", registry: registry, owner: "acme", registration: forge.LegacyRegistration, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := resolveGlobalTrustBinding(test.registry, test.owner, test.registration)
			if (err != nil) != test.wantErr {
				t.Fatalf("resolveGlobalTrustBinding(%v, %q, %q) error = %v, wantErr %v", test.registry != nil, test.owner, test.registration, err, test.wantErr)
			}
		})
	}
}

// TestWorkItemCommenterAndLinkerWiring pins the #727 wiring seam: both
// capabilities are built from the explicitly configured comment identity and
// are nil when that identity is absent — never a fallback to the read
// observer.
func TestWorkItemCommenterAndLinkerWiring(t *testing.T) {
	commentClient, err := couriergithub.New("comment-token")
	if err != nil {
		t.Fatal(err)
	}
	commentObserver := couriergithub.Observer{Client: commentClient}
	clientlessObserver := couriergithub.Observer{}

	if got := workItemCommenter(commentObserver); got == nil {
		t.Fatal("workItemCommenter() = nil, want a commenter for a configured identity")
	}
	if got := workItemCommenter(nil); got != nil {
		t.Fatalf("workItemCommenter(nil) = %v, want nil", got)
	}
	if got := workItemCommenter(observerWithHeadResolver{}); got != nil {
		t.Fatalf("workItemCommenter(non-GitHub observer) = %v, want nil", got)
	}
	if got := workItemCommenter(clientlessObserver); got != nil {
		t.Fatalf("workItemCommenter(clientless observer) = %v, want nil", got)
	}

	if got := workItemLinker(commentObserver); got == nil {
		t.Fatal("workItemLinker() = nil, want a linker for a configured identity")
	}
	if got := workItemLinker(nil); got != nil {
		t.Fatalf("workItemLinker(nil) = %v, want nil", got)
	}
	if got := workItemLinker(observerWithHeadResolver{}); got != nil {
		t.Fatalf("workItemLinker(non-GitHub observer) = %v, want nil", got)
	}
	if got := workItemLinker(clientlessObserver); got != nil {
		t.Fatalf("workItemLinker(clientless observer) = %v, want nil", got)
	}

	linker := workItemLinker(commentObserver)
	if got := linker.CommitLink("acme/demo", "abc123"); got != "https://github.com/acme/demo/commit/abc123" {
		t.Fatalf("CommitLink() = %q, want the forge-web commit URL", got)
	}
	if got := linker.FileLink("acme/demo", "docs/readme.md", "abc123"); got != "https://github.com/acme/demo/blob/abc123/docs/readme.md" {
		t.Fatalf("FileLink() = %q, want the forge-web file URL", got)
	}
}

// TestWorkItemCommenterPostsThroughCommentCredential pins the #727 identity
// separation end to end: the close announcement is a POST to the issue
// comments endpoint authenticated with the comment credential — never the
// read observer's token — and the write only happens because the resolved
// provider offers the comment-work-item capability.
func TestWorkItemCommenterPostsThroughCommentCredential(t *testing.T) {
	var (
		mu       sync.Mutex
		verb     string
		postedTo string
		auth     string
		payload  string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		verb = r.Method
		postedTo = r.URL.Path
		auth = r.Header.Get("Authorization")
		payload = string(body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":11,"body":"posted"}`))
	}))
	defer server.Close()

	client, err := couriergithub.NewClient(server.URL, "comment-token")
	if err != nil {
		t.Fatal(err)
	}
	commenter := workItemCommenter(couriergithub.Observer{Client: client})
	if commenter == nil {
		t.Fatal("workItemCommenter() = nil, want a commenter")
	}
	run := &courierv1alpha1.CoderRun{
		Spec: courierv1alpha1.CoderRunSpec{Repo: "acme/demo", Ref: 42},
	}
	if err := commenter.CommentWorkItem(context.Background(), run, "the evidence is in"); err != nil {
		t.Fatalf("CommentWorkItem: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if verb != http.MethodPost || postedTo != "/repos/acme/demo/issues/42/comments" {
		t.Fatalf("post = %s %s, want POST /repos/acme/demo/issues/42/comments", verb, postedTo)
	}
	if auth != "Bearer comment-token" {
		t.Fatalf("Authorization = %q, want the comment credential, never the read token", auth)
	}
	if want := `{"body":"the evidence is in"}`; payload != want {
		t.Fatalf("payload = %s, want %s", payload, want)
	}
}

// TestReviewerFollowUpPosterWiring pins the #1118 write seam: the bounded
// reviewer follow-up poster is built from the explicitly configured comment
// identity and is nil when that identity is absent — never a fallback to the
// read observer — and the notice posts through the comment capability the
// resolved provider offers.
func TestReviewerFollowUpPosterWiring(t *testing.T) {
	commentClient, err := couriergithub.New("comment-token")
	if err != nil {
		t.Fatal(err)
	}
	commentObserver := couriergithub.Observer{Client: commentClient}
	clientlessObserver := couriergithub.Observer{}

	if got := reviewerFollowUpPoster(commentObserver); got == nil {
		t.Fatal("reviewerFollowUpPoster() = nil, want a poster for a configured identity")
	}
	if got := reviewerFollowUpPoster(nil); got != nil {
		t.Fatalf("reviewerFollowUpPoster(nil) = %v, want nil", got)
	}
	if got := reviewerFollowUpPoster(observerWithHeadResolver{}); got != nil {
		t.Fatalf("reviewerFollowUpPoster(non-GitHub observer) = %v, want nil", got)
	}
	if got := reviewerFollowUpPoster(clientlessObserver); got != nil {
		t.Fatalf("reviewerFollowUpPoster(clientless observer) = %v, want nil", got)
	}
}

// TestReviewerFollowUpPosterPostsThroughCommentCredential pins the #1118
// identity separation end to end: the follow-up notice is a POST to the pull
// request's comment endpoint authenticated with the comment credential — never
// the read observer's token — and the write only happens because the resolved
// provider offers the comment capability.
func TestReviewerFollowUpPosterPostsThroughCommentCredential(t *testing.T) {
	var (
		mu       sync.Mutex
		verb     string
		postedTo string
		auth     string
		payload  string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		verb = r.Method
		postedTo = r.URL.Path
		auth = r.Header.Get("Authorization")
		payload = string(body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":12,"body":"posted"}`))
	}))
	defer server.Close()

	client, err := couriergithub.NewClient(server.URL, "comment-token")
	if err != nil {
		t.Fatal(err)
	}
	poster := reviewerFollowUpPoster(couriergithub.Observer{Client: client})
	if poster == nil {
		t.Fatal("reviewerFollowUpPoster() = nil, want a poster")
	}
	if err := poster.PostReviewerFollowUp(context.Background(), "acme/demo", 42, "please re-review the answers"); err != nil {
		t.Fatalf("PostReviewerFollowUp: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if verb != http.MethodPost || postedTo != "/repos/acme/demo/issues/42/comments" {
		t.Fatalf("post = %s %s, want POST /repos/acme/demo/issues/42/comments", verb, postedTo)
	}
	if auth != "Bearer comment-token" {
		t.Fatalf("Authorization = %q, want the comment credential, never the read token", auth)
	}
	if want := `{"body":"please re-review the answers"}`; payload != want {
		t.Fatalf("payload = %s, want %s", payload, want)
	}
}

// TestOperatorCredentialSeamResolvesSecureObserver pins the #638 fix at the
// resolution layer: with the legacy credential flags cleared, the observer
// seam alone resolves the one upstream credential Secret, and without a seam
// the legacy fallback is unchanged.
func TestOperatorCredentialSeamResolvesSecureObserver(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "forge-creds", Namespace: "courier-system"},
			Data:       map[string][]byte{"token": []byte("single-secret-token")},
		},
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "courier-github", Namespace: "courier-system"},
			Data:       map[string][]byte{"token": []byte("legacy-token")},
		},
	).Build()
	ctx := context.Background()

	secret, key, err := resolveOperatorForgeCredential("forge-creds", "", "", "", "", "")
	if err != nil {
		t.Fatalf("resolveOperatorForgeCredential: %v", err)
	}
	token, err := loadGitHubToken(ctx, reader, "courier-system", secret, key)
	if err != nil {
		t.Fatalf("loadGitHubToken: %v", err)
	}
	if token != "single-secret-token" {
		t.Fatalf("seam credential = %q, want the single upstream credential", token)
	}
	observer, err := githubObserver(ctx, reader, "courier-system", secret, key, nil, nil)
	if err != nil {
		t.Fatalf("githubObserver: %v", err)
	}
	if observer == nil {
		t.Fatal("clearing the legacy credential flags left secure mode without an observer credential")
	}

	secret, key, err = resolveOperatorForgeCredential("", "", "", "", "courier-github", "")
	if err != nil {
		t.Fatalf("resolveOperatorForgeCredential legacy fallback: %v", err)
	}
	token, err = loadGitHubToken(ctx, reader, "courier-system", secret, key)
	if err != nil {
		t.Fatalf("loadGitHubToken legacy fallback: %v", err)
	}
	if token != "legacy-token" {
		t.Fatalf("legacy fallback credential = %q, want the legacy Secret token", token)
	}
}

// TestBuildSecureControlAcceptsObserverSeamOnSecureSecret pins the issue's
// desired shape: one Secret is the registration's credential and the trusted
// observer's credential at once, with no legacy pod exposure.
func TestBuildSecureControlAcceptsObserverSeamOnSecureSecret(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := couriergithub.New("single-secret-token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := buildSecureControl(secureConfig{
		providersFile:  registryFile,
		runNamespace:   "runs",
		observer:       couriergithub.Observer{Client: client},
		observerSecret: "forge-creds",
		restConfig:     &rest.Config{Host: "https://127.0.0.1:1"},
	}); err != nil {
		t.Fatalf("a secure registration's Secret reached by the observer-only seam must start, got %v", err)
	}
}

// TestBuildSecureControlRejectsObserverSeamNamedAsPodExposedSecret rejects an
// observer seam Secret that any pod-injection flag exposes: either legacy
// credential Secret or the executor environment Secret (#638). The comparison
// trims both sides, so a padded name cannot slip past it.
func TestBuildSecureControlRejectsObserverSeamNamedAsPodExposedSecret(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := couriergithub.New("single-secret-token")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name           string
		observerSecret string
		expose         func(config *secureConfig)
		wantFlag       string
	}{
		{
			name:           "git",
			observerSecret: "shared-secret",
			expose:         func(config *secureConfig) { config.legacyGitSecret = "shared-secret" },
			wantFlag:       "--git-credential-secret",
		},
		{
			name:           "api",
			observerSecret: "shared-secret",
			expose:         func(config *secureConfig) { config.legacyAPISecret = "shared-secret" },
			wantFlag:       "--github-credential-secret",
		},
		{
			name:           "env",
			observerSecret: "shared-secret",
			expose:         func(config *secureConfig) { config.executorEnvSecret = "shared-secret" },
			wantFlag:       "--executor-environment-secret",
		},
		{
			name:           "padded seam name",
			observerSecret: "  shared-secret  ",
			expose:         func(config *secureConfig) { config.executorEnvSecret = "shared-secret" },
			wantFlag:       "--executor-environment-secret",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := secureConfig{
				providersFile:  registryFile,
				runNamespace:   "runs",
				observer:       couriergithub.Observer{Client: client},
				observerSecret: test.observerSecret,
				restConfig:     &rest.Config{Host: "https://127.0.0.1:1"},
			}
			test.expose(&config)
			_, err := buildSecureControl(config)
			if err == nil || !strings.Contains(err.Error(), "observer credential Secret") {
				t.Fatalf("an observer seam that is also pod-injected must fail startup, got %v", err)
			}
			if !strings.Contains(err.Error(), test.wantFlag) {
				t.Fatalf("the overlap error must name the exposing flag %q, got %v", test.wantFlag, err)
			}
		})
	}
}

// recordingForgeTransport records every request the GitHub client makes and
// answers repository reads, so wiring tests can assert the destination host
// and path without any network.
type recordingForgeTransport struct {
	requests []*http.Request
}

func (t *recordingForgeTransport) Do(req *http.Request) (*http.Response, error) {
	t.requests = append(t.requests, req.Clone(context.Background()))
	body := io.NopCloser(strings.NewReader(`{"id":7,"full_name":"acme/widgets","default_branch":"main"}`))
	return &http.Response{
		StatusCode: http.StatusOK,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       body,
	}, nil
}

func TestSecureAdmissionProviderHonorsRegistrationEndpoint(t *testing.T) {
	const operatorToken = "operator-read-token"
	tests := []struct {
		name     string
		endpoint string
		wantHost string
		wantPath string
	}{
		{
			name:     "enterprise registration keeps reads on its own host and API prefix",
			endpoint: "https://ghes.example.test/api/v3",
			wantHost: "ghes.example.test",
			wantPath: "/api/v3/repos/acme/widgets",
		},
		{
			name:     "enterprise API prefix keeps its path with a trailing slash",
			endpoint: "https://ghes.example.test/api/v3/",
			wantHost: "ghes.example.test",
			wantPath: "/api/v3/repos/acme/widgets",
		},
		{
			name:     "github.com registration keeps the default destination",
			endpoint: "https://api.github.com/",
			wantHost: "api.github.com",
			wantPath: "/repos/acme/widgets",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			registryFile := filepath.Join(t.TempDir(), "providers.json")
			providers := fmt.Sprintf(`{"providers":[{"name":"primary","type":"github","endpoint":%q,"credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`, test.endpoint)
			if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
				t.Fatal(err)
			}
			transport := &recordingForgeTransport{}
			observerClient, err := couriergithub.NewClient("https://unexpected.invalid/", operatorToken, transport)
			if err != nil {
				t.Fatal(err)
			}
			control, err := buildSecureControl(secureConfig{
				providersFile: registryFile,
				runNamespace:  "runs",
				harnessImage:  "harness:test",
				probeImage:    "busybox:test",
				observer:      couriergithub.Observer{Client: observerClient},
				operatorNS:    "courier-system",
				restConfig:    &rest.Config{Host: "https://127.0.0.1:1"},
			})
			if err != nil {
				t.Fatalf("buildSecureControl: %v", err)
			}
			registration, err := control.Config.Registry.Select("acme/widgets")
			if err != nil {
				t.Fatalf("select registration: %v", err)
			}
			admission, err := control.Config.Providers(context.Background(), registration)
			if err != nil {
				t.Fatalf("providers factory: %v", err)
			}
			if got := admission.Provider.Config().Endpoint; got != test.endpoint {
				t.Fatalf("provider endpoint = %q, want %q", got, test.endpoint)
			}
			repo, err := admission.Policy.ResolveRepository(context.Background(), "acme/widgets")
			if err != nil || repo.Canonical != "acme/widgets" {
				t.Fatalf("resolve repository = %#v, %v", repo, err)
			}
			if len(transport.requests) != 1 {
				t.Fatalf("recorded %d requests, want exactly one", len(transport.requests))
			}
			req := transport.requests[0]
			if req.URL.Host == "api.github.com" && test.wantHost != "api.github.com" {
				t.Fatalf("a custom registration must not reach the public API: host = %q", req.URL.Host)
			}
			if req.URL.Host != test.wantHost {
				t.Fatalf("request host = %q, want %q", req.URL.Host, test.wantHost)
			}
			if req.URL.Path != test.wantPath {
				t.Fatalf("request path = %q, want %q", req.URL.Path, test.wantPath)
			}
			if got := req.Header.Get("Authorization"); got != "Bearer "+operatorToken {
				t.Fatalf("authorization = %q, want the operator read identity carried over", got)
			}
		})
	}
}

// observationRecordingTransport answers the operator's observation reads
// (head listings, exact pull-request reads, check runs, commit statuses) and
// records every request destination, so wiring tests can assert which host
// each read reached without any network.
type observationRecordingTransport struct {
	requests []*http.Request
}

func (t *observationRecordingTransport) Do(req *http.Request) (*http.Response, error) {
	t.requests = append(t.requests, req.Clone(context.Background()))
	var body string
	switch path := req.URL.Path; {
	case strings.HasSuffix(path, "/pulls"):
		body = `[{"number":7,"state":"open","head":{"ref":"agent/work","sha":"headsha","repo":{"full_name":"acme/widgets"}},"base":{"ref":"main","repo":{"full_name":"acme/widgets"}}}]`
	case strings.HasSuffix(path, "/pulls/7"):
		body = `{"number":7,"state":"open","head":{"ref":"agent/work","sha":"headsha","repo":{"full_name":"acme/widgets"}},"base":{"ref":"main","repo":{"full_name":"acme/widgets"}}}`
	case strings.HasSuffix(path, "/check-runs"):
		body = `{"total_count":1,"check_runs":[{"name":"unit","status":"completed","conclusion":"success"}]}`
	case strings.HasSuffix(path, "/status"):
		body = `{"total_count":0,"statuses":[]}`
	default:
		body = `{}`
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

// TestObserverReadsRouteThroughRegistrationEndpoint is the #377 wiring test:
// every operator-side forge read — post-review CI observation, existing-PR
// head resolution, post-review merge observation, and the Dispatch PR-state
// check — must go to the host of the registration serving the repository, and
// a deployment with no registry must stay on the GitHub.com default.
func TestObserverReadsRouteThroughRegistrationEndpoint(t *testing.T) {
	const operatorToken = "operator-read-token"
	tests := []struct {
		name        string
		useRegistry bool
		wantHost    string
		wantPrefix  string
	}{
		{
			name:        "enterprise registration keeps observation reads on its own host",
			useRegistry: true,
			wantHost:    "ghes.example.test",
			wantPrefix:  "/api/v3/repos/acme/widgets",
		},
		{
			name:        "no registry keeps the GitHub.com default destination",
			useRegistry: false,
			wantHost:    "api.github.com",
			wantPrefix:  "/repos/acme/widgets",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var registry *forge.Registry
			if test.useRegistry {
				registryFile := filepath.Join(t.TempDir(), "providers.json")
				providers := `{"providers":[{"name":"ghe","type":"github","endpoint":"https://ghes.example.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/*"]}]}`
				if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
					t.Fatal(err)
				}
				loaded, err := loadForgeRegistry(registryFile)
				if err != nil {
					t.Fatalf("loadForgeRegistry: %v", err)
				}
				registry = loaded
			}
			transport := &observationRecordingTransport{}
			client, err := couriergithub.New(operatorToken, transport)
			if err != nil {
				t.Fatal(err)
			}
			observer := couriergithub.Observer{Client: client, Registrations: registry}
			ctx := context.Background()

			observation, err := observer.Observe(ctx, "acme/widgets", controller.HeadRef{Branch: "agent/work"})
			if err != nil || observation.PR != "7" || len(observation.Checks) != 1 {
				t.Fatalf("Observe() = %#v, %v", observation, err)
			}
			resolver := existingPRHeadResolver(observer)
			if resolver == nil {
				t.Fatal("existingPRHeadResolver() returned nil for the GitHub observer")
			}
			head, err := resolver.ResolveHead(ctx, &courierv1alpha1.CoderRun{Spec: courierv1alpha1.CoderRunSpec{Repo: "acme/widgets", Ref: 7}})
			if err != nil || head.Branch != "agent/work" {
				t.Fatalf("ResolveHead() = %#v, %v", head, err)
			}
			reader := pullRequestReader(observer)
			if reader == nil {
				t.Fatal("pullRequestReader() returned nil for the GitHub observer")
			}
			pull, err := reader.ReadPullRequest(ctx, forge.PullRequestRef{Repo: "acme/widgets", Number: 7})
			if err != nil || pull.Number != 7 {
				t.Fatalf("ReadPullRequest() = %#v, %v", pull, err)
			}
			checker, err := dispatchPRStateChecker(observer)
			if err != nil {
				t.Fatalf("dispatchPRStateChecker: %v", err)
			}
			state, err := checker.CheckPullRequestState(ctx, "acme/widgets", 7)
			if err != nil || state.State != "open" {
				t.Fatalf("Dispatch PR-state check = %#v, %v", state, err)
			}

			if len(transport.requests) == 0 {
				t.Fatal("no observation requests recorded")
			}
			for _, req := range transport.requests {
				if req.URL.Host != test.wantHost {
					t.Fatalf("observation read for %s went to %q, want %q", req.URL.Path, req.URL.Host, test.wantHost)
				}
				if !strings.HasPrefix(req.URL.Path, test.wantPrefix) {
					t.Fatalf("observation read path = %q, want prefix %q", req.URL.Path, test.wantPrefix)
				}
				if got := req.Header.Get("Authorization"); got != "Bearer "+operatorToken {
					t.Fatalf("authorization = %q, want the operator read identity carried over", got)
				}
			}
		})
	}
}

// TestGithubObserverCarriesRegistry pins the production constructor handoff:
// the loaded registry rides onto the observer that every observation read
// routes through, so wiring the registry is not merely a parameter that the
// adapters happen to bypass.
func TestGithubObserverCarriesRegistry(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"ghe","type":"github","endpoint":"https://ghes.example.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	registry, err := loadForgeRegistry(registryFile)
	if err != nil {
		t.Fatalf("loadForgeRegistry: %v", err)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "courier-github", Namespace: "courier-system"},
		Data:       map[string][]byte{"token": []byte("operator-read-token")},
	}).Build()

	trusted, err := controller.NewTrustedReviewerPolicy([]string{"acme/widgets=review-bot[bot]"})
	if err != nil {
		t.Fatalf("NewTrustedReviewerPolicy: %v", err)
	}
	observer, err := githubObserver(context.Background(), reader, "courier-system", "courier-github", "", registry, trusted)
	if err != nil {
		t.Fatalf("githubObserver() error = %v", err)
	}
	got, ok := observer.(couriergithub.Observer)
	if !ok {
		t.Fatalf("githubObserver() returned %T, want couriergithub.Observer", observer)
	}
	if got.Registrations != registry {
		t.Fatal("githubObserver() did not carry the loaded registry onto the observer")
	}
	if got.TrustedReviewers != trusted {
		t.Fatal("githubObserver() did not carry the trusted reviewer policy onto the observer")
	}
	if _, err := got.ClientForRepository("acme/widgets"); err != nil {
		t.Fatalf("ClientForRepository() error = %v, want the observer to route through the registry", err)
	}
}

// TestObserverRegistryWithoutMatchFailsClosed pins that a loaded registry which
// cannot settle a repository is a read error and never a silent send to the
// observer client's default destination.
func TestObserverRegistryWithoutMatchFailsClosed(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"ghe","type":"github","endpoint":"https://ghes.example.test/api/v3","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["acme/*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	registry, err := loadForgeRegistry(registryFile)
	if err != nil {
		t.Fatalf("loadForgeRegistry: %v", err)
	}
	transport := &observationRecordingTransport{}
	client, err := couriergithub.New("operator-read-token", transport)
	if err != nil {
		t.Fatal(err)
	}
	observer := couriergithub.Observer{Client: client, Registrations: registry}
	ctx := context.Background()

	if _, err := observer.Observe(ctx, "other/widgets", controller.HeadRef{Branch: "agent/work"}); err == nil || !strings.Contains(err.Error(), "no provider registration serves") {
		t.Fatalf("Observe() error = %v, want the fail-closed selection error", err)
	}
	if _, err := pullRequestReader(observer).ReadPullRequest(ctx, forge.PullRequestRef{Repo: "other/widgets", Number: 7}); err == nil || !strings.Contains(err.Error(), "no provider registration serves") {
		t.Fatalf("ReadPullRequest() error = %v, want the fail-closed selection error", err)
	}
	checker, err := dispatchPRStateChecker(observer)
	if err != nil {
		t.Fatalf("dispatchPRStateChecker: %v", err)
	}
	if _, err := checker.CheckPullRequestState(ctx, "other/widgets", 7); err == nil || !strings.Contains(err.Error(), "no provider registration serves") {
		t.Fatalf("Dispatch PR-state check error = %v, want the fail-closed selection error", err)
	}
	if len(transport.requests) != 0 {
		t.Fatalf("an unsettled repository made %d requests; it must make none, not fall back to the default host", len(transport.requests))
	}
}

// TestDefaultProbeImageMatchesChartValue keeps the manager's built-in probe
// image and the chart's secure.probeImage in lockstep. A deployment through
// the chart and a bare binary with defaults must probe with the same image,
// and that image must be pinned by digest so a republished tag cannot change
// the code that decides whether a node passes preflight. The digest is what
// pins the image; the tag beside it is documentation of which release that
// digest belongs to.
func TestDefaultProbeImageMatchesChartValue(t *testing.T) {
	pinned := regexp.MustCompile(`^[^@\s]+@sha256:[0-9a-f]{64}$`)
	if !pinned.MatchString(defaultsProbeImage) {
		t.Fatalf("defaultsProbeImage = %q, want a digest-pinned image reference", defaultsProbeImage)
	}

	data, err := os.ReadFile(filepath.Join("..", "charts", "courier", "values.yaml"))
	if err != nil {
		t.Fatalf("read chart values: %v", err)
	}
	var values struct {
		Secure struct {
			ProbeImage string `json:"probeImage"`
		} `json:"secure"`
	}
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatalf("parse chart values: %v", err)
	}
	chartImage := strings.TrimSpace(values.Secure.ProbeImage)
	if !pinned.MatchString(chartImage) {
		t.Fatalf("chart secure.probeImage = %q, want a digest-pinned image reference", chartImage)
	}
	if chartImage != defaultsProbeImage {
		t.Fatalf("chart secure.probeImage = %q, manager default = %q; they must name the same pinned image", chartImage, defaultsProbeImage)
	}
}

func TestValidateRebaseModelAssistFlags(t *testing.T) {
	tests := []struct {
		name         string
		enabled      bool
		gatewayURL   string
		maxFileBytes int
		maxDiffBytes int
		wantErr      string // substring required in the error; empty means no error
	}{
		{name: "disabled needs no gateway"},
		{name: "enabled with gateway", enabled: true, gatewayURL: "http://gateway:4000/v1"},
		{
			name:    "enabled without gateway",
			enabled: true,
			wantErr: "--rebase-model-gateway-url is not set",
		},
		{
			name:       "enabled with blank gateway",
			enabled:    true,
			gatewayURL: "   ",
			wantErr:    "--rebase-model-gateway-url is not set",
		},
		{
			name:         "configured bounds",
			enabled:      true,
			gatewayURL:   "http://gateway:4000/v1",
			maxFileBytes: 131072,
			maxDiffBytes: 65536,
		},
		{
			name:         "negative file bound",
			maxFileBytes: -1,
			wantErr:      "--rebase-model-assist-max-file-bytes must not be negative",
		},
		{
			name:         "negative diff bound",
			maxDiffBytes: -1,
			wantErr:      "--rebase-model-assist-max-diff-bytes must not be negative",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateRebaseModelAssistFlags(test.enabled, test.gatewayURL, test.maxFileBytes, test.maxDiffBytes)
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("validateRebaseModelAssistFlags() error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("validateRebaseModelAssistFlags() error = %v, want it to contain %q", err, test.wantErr)
			}
		})
	}
}

func TestValidateEvidenceFlags(t *testing.T) {
	tests := []struct {
		name      string
		keySecret string
		service   string
		bind      string
		wantErr   string // substring required in the error; empty means no error
	}{
		{
			name: "all empty disables wiring",
		},
		{
			name:      "key secret and service pair",
			keySecret: "courier-evidence-key",
			service:   "http://evidence-intake:8443",
		},
		{
			name:      "key secret, service, and bind",
			keySecret: "courier-evidence-key",
			service:   "http://evidence-intake:8443",
			bind:      "0.0.0.0:8443",
		},
		{
			name:      "key secret without service",
			keySecret: "courier-evidence-key",
			wantErr:   "both --evidence-intake-key-secret and --evidence-intake-service",
		},
		{
			name:    "service without key secret",
			service: "http://evidence-intake:8443",
			wantErr: "both --evidence-intake-key-secret and --evidence-intake-service",
		},
		{
			name:    "bind without key secret",
			bind:    "0.0.0.0:8443",
			wantErr: "--evidence-intake-bind requires --evidence-intake-key-secret",
		},
		{
			name:      "whitespace-only bind ignored",
			keySecret: "courier-evidence-key",
			service:   "http://evidence-intake:8443",
			bind:      "   ",
		},
		{
			// Settled decision: key+service without bind stays legal so
			// deployments that predate --evidence-intake-bind keep starting.
			// main() logs that capture POSTs will be refused.
			name:      "key secret and service without bind stays valid",
			keySecret: "courier-evidence-key",
			service:   "http://evidence-intake:8443",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateEvidenceFlags(test.keySecret, test.service, test.bind)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("validateEvidenceFlags() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("validateEvidenceFlags() error = %q, want it to mention %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateEvidenceFlags() error = %v, want none", err)
			}
		})
	}
}

func TestParseGitGuardCIDRFlag(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    []string
		wantErr string
	}{
		{name: "single", value: "140.82.112.0/20", want: []string{"140.82.112.0/20"}},
		{name: "multiple with spaces", value: " 140.82.112.0/20, 185.199.108.0/22 ", want: []string{"140.82.112.0/20", "185.199.108.0/22"}},
		{
			name:  "host bits canonicalized",
			value: "140.82.112.9/20",
			want:  []string{"140.82.112.0/20"},
		},
		{name: "ipv6", value: "2606:50c0::/32", want: []string{"2606:50c0::/32"}},
		{name: "malformed", value: "not-a-cidr", wantErr: "invalid --git-guard-forge-cidrs entry"},
		{name: "empty entry", value: "10.0.0.0/8,,", wantErr: "invalid --git-guard-forge-cidrs entry"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := parseGitGuardCIDRFlag(test.value)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("parseGitGuardCIDRFlag(%q) error = %v, want it to contain %q", test.value, err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseGitGuardCIDRFlag(%q) error = %v, want nil", test.value, err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("parseGitGuardCIDRFlag(%q) = %v, want %v", test.value, got, test.want)
			}
		})
	}
}

// stalledReader mimics an API server that accepts the connection but never
// answers: every Get blocks until the caller's context ends.
type stalledReader struct{ client.Reader }

func (stalledReader) Get(ctx context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestStartupReadsSurfaceDeadlineErrors(t *testing.T) {
	reader := stalledReader{}

	t.Run("evidence intake key read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		_, err := loadEvidenceKey(ctx, reader, "courier-system", "courier-evidence-key")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("loadEvidenceKey() error = %v, want a deadline-exceeded error", err)
		}
		if !strings.Contains(err.Error(), "read evidence intake key Secret courier-system/courier-evidence-key") {
			t.Fatalf("loadEvidenceKey() error = %q, want it to name the failing read", err)
		}
	})

	t.Run("GitHub observer read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		_, err := githubObserver(ctx, reader, "courier-system", "courier-github", "", nil, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("githubObserver() error = %v, want a deadline-exceeded error", err)
		}
		if !strings.Contains(err.Error(), "read GitHub credential Secret courier-system/courier-github") {
			t.Fatalf("githubObserver() error = %q, want it to name the failing read", err)
		}
	})

	t.Run("contribution admission token read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		_, err := loadAdmissionToken(ctx, reader, "courier-system", "contribution admission", "courier-admission-token", "token")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("loadAdmissionToken() error = %v, want a deadline-exceeded error", err)
		}
		if !strings.Contains(err.Error(), "read contribution admission key Secret courier-system/courier-admission-token") {
			t.Fatalf("loadAdmissionToken() error = %q, want it to name the failing read", err)
		}
	})
}

func TestLoadEvidenceKey(t *testing.T) {
	const keyValue = "a-test-hmac-key-of-some-length"

	tests := []struct {
		name       string
		namespace  string
		secretName string
		data       map[string][]byte // nil: no Secret in the namespace
		want       []byte
		wantErr    string // substring required in the error
	}{
		{
			name:       "happy path",
			namespace:  "courier-system",
			secretName: "courier-evidence-key",
			data:       map[string][]byte{"key": []byte(keyValue)},
			want:       []byte(keyValue),
		},
		{
			name:       "secret missing",
			namespace:  "courier-system",
			secretName: "courier-evidence-key",
			wantErr:    "not found",
		},
		{
			name:       "no key entry",
			namespace:  "courier-system",
			secretName: "courier-evidence-key",
			data:       map[string][]byte{"other": []byte("not-the-key")},
			wantErr:    `no non-empty "key" entry`,
		},
		{
			name:       "whitespace-only key",
			namespace:  "courier-system",
			secretName: "courier-evidence-key",
			data:       map[string][]byte{"key": []byte("   ")},
			wantErr:    `no non-empty "key" entry`,
		},
		{
			name:       "empty namespace",
			namespace:  "",
			secretName: "courier-evidence-key",
			data:       map[string][]byte{"key": []byte(keyValue)},
			wantErr:    "POD_NAMESPACE",
		},
		{
			name:       "empty name",
			namespace:  "courier-system",
			secretName: "",
			data:       map[string][]byte{"key": []byte(keyValue)},
			wantErr:    "name is required",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatalf("add core scheme: %v", err)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme)
			if test.data != nil {
				builder = builder.WithRuntimeObjects(&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "courier-evidence-key",
						Namespace: "courier-system",
					},
					Data: test.data,
				})
			}
			fakeClient := builder.Build()

			got, err := loadEvidenceKey(context.Background(), fakeClient, test.namespace, test.secretName)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("loadEvidenceKey() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("loadEvidenceKey() error = %q, want it to mention %q", err, test.wantErr)
				}
				if strings.Contains(err.Error(), keyValue) {
					t.Fatalf("loadEvidenceKey() error = %q must not contain the key value", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadEvidenceKey() error = %v", err)
			}
			if !bytes.Equal(got, test.want) {
				t.Fatalf("loadEvidenceKey() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestValidateContributeAdmissionFlags(t *testing.T) {
	tests := []struct {
		name      string
		bind      string
		keySecret string
		wantErr   string
	}{
		{name: "both empty disables the API", bind: "", keySecret: ""},
		{name: "secret without bind is legal but inert", bind: "", keySecret: "courier-admission-token"},
		{name: "pair configured", bind: ":8083", keySecret: "courier-admission-token"},
		{
			name:      "bind without secret authenticates nothing",
			bind:      ":8083",
			keySecret: "",
			wantErr:   "--contribute-admission-bind requires --contribute-admission-key-secret",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateContributeAdmissionFlags(test.bind, test.keySecret)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("validateContributeAdmissionFlags() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("validateContributeAdmissionFlags() error = %q, want it to mention %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateContributeAdmissionFlags() error = %v, want none", err)
			}
		})
	}
}

func TestValidateContributeReadFlags(t *testing.T) {
	tests := []struct {
		name            string
		admissionSecret string
		admissionKey    string
		readSecret      string
		readKey         string
		wantErr         string
	}{
		{name: "no read credential disables the check", readSecret: ""},
		{
			name:            "separate secrets",
			admissionSecret: "courier-admission-token", readSecret: "courier-read-token",
		},
		{
			name:            "same secret different key",
			admissionSecret: "courier-api-token", admissionKey: "admit",
			readSecret: "courier-api-token", readKey: "read",
		},
		{
			name:            "aliased entry authenticates both surfaces",
			admissionSecret: "courier-api-token", admissionKey: "token",
			readSecret: " courier-api-token ", readKey: "token ",
			wantErr: "must not name the same Secret entry",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateContributeReadFlags(test.admissionSecret, test.admissionKey, test.readSecret, test.readKey)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("validateContributeReadFlags() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("validateContributeReadFlags() error = %q, want it to mention %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateContributeReadFlags() error = %v", err)
			}
		})
	}
}

func TestValidateContributeReadTokens(t *testing.T) {
	tests := []struct {
		name           string
		admissionToken string
		readToken      string
		wantErr        string
	}{
		{name: "no read token disables the check", admissionToken: "write-bearer", readToken: ""},
		{name: "distinct bearers", admissionToken: "write-bearer", readToken: "read-bearer"},
		{
			name:           "equal bearers authenticate both surfaces",
			admissionToken: "same-bearer", readToken: "same-bearer",
			wantErr: "byte-identical to the admission token",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateContributeReadTokens(test.admissionToken, test.readToken)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("validateContributeReadTokens() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("validateContributeReadTokens() error = %q, want it to mention %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateContributeReadTokens() error = %v", err)
			}
		})
	}
}

// TestContributeServerConfig pins the manager's own read wiring (#819):
// the status reader travels only with its read token, and the config the
// manager builds is accepted by NewAdmissionServer in both shapes. An
// admission-only deployment — an admission Secret and no read Secret —
// must start, not crash on the reader/token pair rule.
func TestContributeServerConfig(t *testing.T) {
	adapter := adhoc.New(nil, nil)
	tests := []struct {
		name       string
		readToken  string
		wantStatus bool
	}{
		{name: "admission-only leaves the reader unwired", readToken: "", wantStatus: false},
		{name: "a read token brings the reader", readToken: "a-read-bearer-token-of-some-length", wantStatus: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := contributeServerConfig(adapter, "an-admission-bearer-token-of-some-length", ":8083", "courier-system", []string{"courier-system"}, test.readToken)
			if (config.Status != nil) != test.wantStatus {
				t.Fatalf("status reader wired = %v, want %v", config.Status != nil, test.wantStatus)
			}
			if config.ReadToken != test.readToken {
				t.Fatalf("read token = %q, want %q", config.ReadToken, test.readToken)
			}
			if _, err := adhoc.NewAdmissionServer(config); err != nil {
				t.Fatalf("NewAdmissionServer() rejected the manager's own config: %v", err)
			}
		})
	}
}

func TestLoadAdmissionToken(t *testing.T) {
	const tokenValue = "a-test-bearer-token-of-some-length"

	tests := []struct {
		name       string
		namespace  string
		secretName string
		secretKey  string
		data       map[string][]byte // nil: no Secret in the namespace
		want       string
		wantErr    string // substring required in the error
	}{
		{
			name:       "happy path with the default key",
			namespace:  "courier-system",
			secretName: "courier-admission-token",
			data:       map[string][]byte{"token": []byte(tokenValue)},
			want:       tokenValue,
		},
		{
			name:       "explicit key override",
			namespace:  "courier-system",
			secretName: "courier-admission-token",
			secretKey:  "bearer",
			data:       map[string][]byte{"bearer": []byte(tokenValue)},
			want:       tokenValue,
		},
		{
			name:       "secret missing",
			namespace:  "courier-system",
			secretName: "courier-admission-token",
			wantErr:    "not found",
		},
		{
			name:       "no token entry",
			namespace:  "courier-system",
			secretName: "courier-admission-token",
			data:       map[string][]byte{"other": []byte("not-the-token")},
			wantErr:    `no non-empty "token" entry`,
		},
		{
			name:       "whitespace-only token",
			namespace:  "courier-system",
			secretName: "courier-admission-token",
			data:       map[string][]byte{"token": []byte("   ")},
			wantErr:    `no non-empty "token" entry`,
		},
		{
			name:       "empty namespace",
			namespace:  "",
			secretName: "courier-admission-token",
			data:       map[string][]byte{"token": []byte(tokenValue)},
			wantErr:    "POD_NAMESPACE",
		},
		{
			name:       "empty name",
			namespace:  "courier-system",
			secretName: "",
			data:       map[string][]byte{"token": []byte(tokenValue)},
			wantErr:    "name is required",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatalf("add core scheme: %v", err)
			}
			builder := fake.NewClientBuilder().WithScheme(scheme)
			if test.data != nil {
				builder = builder.WithRuntimeObjects(&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "courier-admission-token",
						Namespace: "courier-system",
					},
					Data: test.data,
				})
			}
			fakeClient := builder.Build()

			got, err := loadAdmissionToken(context.Background(), fakeClient, test.namespace, "contribution admission", test.secretName, test.secretKey)
			if test.wantErr != "" {
				if err == nil {
					t.Fatalf("loadAdmissionToken() error = nil, want error mentioning %q", test.wantErr)
				}
				if !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("loadAdmissionToken() error = %q, want it to mention %q", err, test.wantErr)
				}
				if strings.Contains(err.Error(), tokenValue) {
					t.Fatalf("loadAdmissionToken() error = %q must not contain the token value", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("loadAdmissionToken() error = %v", err)
			}
			if got != test.want {
				t.Fatalf("loadAdmissionToken() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCronLaneGroups(t *testing.T) {
	schedules := []cron.Schedule{
		{Name: "a", Lane: "frontier"},
		{Name: "b", Lane: "local"},
		{Name: "c", Lane: "frontier"},
	}
	groups := cronLaneGroups(schedules)
	if len(groups) != 2 {
		t.Fatalf("len(groups) = %d, want 2", len(groups))
	}
	if groups[0].lane != "frontier" || len(groups[0].schedules) != 2 ||
		groups[0].schedules[0].Name != "a" || groups[0].schedules[1].Name != "c" {
		t.Fatalf("frontier group = %+v", groups[0])
	}
	if groups[1].lane != "local" || len(groups[1].schedules) != 1 || groups[1].schedules[0].Name != "b" {
		t.Fatalf("local group = %+v", groups[1])
	}
	if groups := cronLaneGroups(nil); len(groups) != 0 {
		t.Fatalf("empty input produced %+v", groups)
	}
}

func TestResolveOwnership(t *testing.T) {
	tests := []struct {
		name        string
		input       ownershipInput
		wantOwned   []string
		wantWatched []string
		wantErr     string
	}{
		{
			name:  "legacy with no list keeps the all-namespaces default",
			input: ownershipInput{podNamespace: "courier-system"},
		},
		{
			name:  "explicit list is authoritative and adds the operator namespace to the watch set",
			input: ownershipInput{owned: []string{"runs-a", "runs-b"}, podNamespace: "courier-system"},
			wantOwned: []string{
				"runs-a", "runs-b",
			},
			wantWatched: []string{"runs-a", "runs-b", "courier-system"},
		},
		{
			name:  "duplicate and whitespace entries collapse",
			input: ownershipInput{owned: []string{" runs-a ", "runs-a", "runs-a"}},
			wantOwned: []string{
				"runs-a",
			},
			wantWatched: []string{"runs-a"},
		},
		{
			name:    "empty and invalid names fail closed",
			input:   ownershipInput{owned: []string{"Bad_Namespace"}},
			wantErr: "not a valid namespace name",
		},
		{
			name:    "blank entries fail closed",
			input:   ownershipInput{owned: []string{"runs-a", " "}},
			wantErr: "not a valid namespace name",
		},
		{
			name:  "secure without a list owns exactly its run namespace",
			input: ownershipInput{secureMode: true, runNamespace: "runs-a", podNamespace: "runs-a"},
			wantOwned: []string{
				"runs-a",
			},
			wantWatched: []string{"runs-a"},
		},
		{
			name:    "secure requires its run namespace",
			input:   ownershipInput{secureMode: true},
			wantErr: "requires --run-namespace",
		},
		{
			name:    "secure rejects a boundary that excludes its run namespace",
			input:   ownershipInput{secureMode: true, runNamespace: "runs-a", owned: []string{"runs-b"}},
			wantErr: "must be among the --owned-namespace values",
		},
		{
			name:  "secure accepts a boundary carrying its run namespace",
			input: ownershipInput{secureMode: true, runNamespace: "runs-a", owned: []string{"runs-a", "runs-b"}, podNamespace: "courier-system"},
			wantOwned: []string{
				"runs-a", "runs-b",
			},
			wantWatched: []string{"runs-a", "runs-b", "courier-system"},
		},
		{
			name:  "discovery is allowed where the operator namespace is owned",
			input: ownershipInput{owned: []string{"runs-a"}, podNamespace: "runs-a", discoveryEnabled: true},
			wantOwned: []string{
				"runs-a",
			},
			wantWatched: []string{"runs-a"},
		},
		{
			name:    "discovery fails closed when the operator namespace is foreign",
			input:   ownershipInput{owned: []string{"runs-a"}, podNamespace: "courier-system", discoveryEnabled: true},
			wantErr: "materialize CoderRuns in the operator namespace",
		},
		{
			name:    "secure discovery fails closed when the operator runs outside the run namespace",
			input:   ownershipInput{secureMode: true, runNamespace: "runs-a", podNamespace: "courier-system", discoveryEnabled: true},
			wantErr: "materialize CoderRuns in the operator namespace",
		},
		{
			name:  "an unbounded legacy deployment discovers freely",
			input: ownershipInput{podNamespace: "courier-system", discoveryEnabled: true},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			owned, watched, err := resolveOwnership(test.input)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveOwnership: %v", err)
			}
			if !reflect.DeepEqual(owned, test.wantOwned) {
				t.Fatalf("owned = %q, want %q", owned, test.wantOwned)
			}
			if !reflect.DeepEqual(watched, test.wantWatched) {
				t.Fatalf("watched = %q, want %q", watched, test.wantWatched)
			}
		})
	}
}

// TestLaneProfileMetricNamespaces pins the lane-metric LaneProfile scope:
// without the bootstrap seam it is exactly the owned run namespaces, and with
// it the operator namespace joins the consulted set — never duplicated when
// already owned, never an empty entry, and never widening an empty boundary
// (the unbounded cluster-wide default stays unscoped). (#837)
func TestLaneProfileMetricNamespaces(t *testing.T) {
	tests := []struct {
		name              string
		owned             []string
		operatorNamespace string
		bootstrapEnabled  bool
		want              []string
	}{
		{
			name:  "without bootstrap the scope is the owned run namespaces",
			owned: []string{"runs-a", "runs-b"},
			want:  []string{"runs-a", "runs-b"},
		},
		{
			name:              "bootstrap adds the operator namespace",
			owned:             []string{"runs-a"},
			operatorNamespace: "courier-system",
			bootstrapEnabled:  true,
			want:              []string{"runs-a", "courier-system"},
		},
		{
			name:              "an already-owned operator namespace is not duplicated",
			owned:             []string{"runs-a", "courier-system"},
			operatorNamespace: "courier-system",
			bootstrapEnabled:  true,
			want:              []string{"runs-a", "courier-system"},
		},
		{
			name:             "an empty operator namespace adds nothing",
			owned:            []string{"runs-a"},
			bootstrapEnabled: true,
			want:             []string{"runs-a"},
		},
		{
			name:              "bootstrap keeps an unbounded boundary unscoped",
			operatorNamespace: "courier-system",
			bootstrapEnabled:  true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := laneProfileMetricNamespaces(test.owned, test.operatorNamespace, test.bootstrapEnabled)
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("lane namespaces = %q, want %q", got, test.want)
			}
		})
	}
}

// TestBootstrapManagedLanesTracksConfigRotation pins the lane-metric filter
// wiring (#837): the filter resolves the profile names the bootstrap config
// actually lists, re-read live from the file so a rotated ConfigMap keeps the
// filter in step with the reconciler, and a read failure surfaces as an
// error rather than a stale or empty lane set.
func TestBootstrapManagedLanesTracksConfigRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bootstrap-lanes.yaml")
	if err := os.WriteFile(path, []byte("profiles:\n  - name: legacy-lane\n    roles:\n      coordinator: test-model\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	provider := &bootstrap.FileProvider{Path: path}
	resolver := bootstrapManagedLanes(provider)

	names, err := resolver(context.Background())
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	if len(names) != 1 || !names["legacy-lane"] {
		t.Fatalf("names = %v, want exactly legacy-lane", names)
	}

	if err := os.WriteFile(path, []byte("profiles:\n  - name: native-lane\n    roles:\n      coordinator: test-model\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	names, err = resolver(context.Background())
	if err != nil {
		t.Fatalf("resolver after rotation: %v", err)
	}
	if len(names) != 1 || !names["native-lane"] {
		t.Fatalf("names after rotation = %v, want exactly native-lane", names)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := resolver(context.Background()); err == nil {
		t.Fatal("resolver on a missing config file = nil error, want failure")
	}
}

// TestReadAPINamespace pins the read API's served namespace: the operator's
// own namespace when the ownership boundary owns it (the namespace the
// operator materializes its runs in, and where bootstrap-managed
// LaneProfiles live), the first owned namespace otherwise.
func TestReadAPINamespace(t *testing.T) {
	tests := []struct {
		name       string
		owned      []string
		operator   string
		wantServed string
		wantErr    string
	}{
		{
			name:       "no ownership boundary serves the operator namespace",
			operator:   "courier-system",
			wantServed: "courier-system",
		},
		{
			name:       "a boundary that owns the operator namespace serves it",
			owned:      []string{"runs-a", "courier-system"},
			operator:   "courier-system",
			wantServed: "courier-system",
		},
		{
			name:       "a boundary that excludes the operator namespace serves the first owned one",
			owned:      []string{"runs-a", "runs-b"},
			operator:   "courier-system",
			wantServed: "runs-a",
		},
		{
			name:    "an unknown operator namespace fails closed",
			wantErr: "POD_NAMESPACE is empty",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			served, err := readAPINamespace(test.owned, test.operator)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want one containing %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("readAPINamespace: %v", err)
			}
			if served != test.wantServed {
				t.Errorf("served = %q, want %q", served, test.wantServed)
			}
		})
	}
}

func TestBuildSecureControlCarriesTokenReviewClusterRole(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	observerClient, err := couriergithub.NewClient("https://api.github.com/", "operator-read-token", &recordingForgeTransport{})
	if err != nil {
		t.Fatal(err)
	}
	observer := couriergithub.Observer{Client: observerClient}
	control, err := buildSecureControl(secureConfig{
		providersFile:   registryFile,
		runNamespace:    "runs",
		observer:        observer,
		restConfig:      &rest.Config{Host: "https://127.0.0.1:1"},
		tokenReviewRole: "native-broker-tokenreview",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := control.Config.TokenReviewClusterRole; got != "native-broker-tokenreview" {
		t.Fatalf("TokenReviewClusterRole = %q, want the configured override", got)
	}
	defaulted, err := buildSecureControl(secureConfig{
		providersFile:   registryFile,
		runNamespace:    "runs",
		observer:        observer,
		restConfig:      &rest.Config{Host: "https://127.0.0.1:1"},
		tokenReviewRole: defaultBrokerTokenReviewClusterRole,
	})
	if err != nil {
		t.Fatal(err)
	}
	if defaulted.Config.TokenReviewClusterRole != defaultBrokerTokenReviewClusterRole {
		t.Fatalf("TokenReviewClusterRole = %q, want the historical default", defaulted.Config.TokenReviewClusterRole)
	}
}

// The operator binds the ClusterRole rendered by secure.yaml.tpl by name, so
// the Go default and the template's fallback literal must never drift.
func TestBrokerTokenReviewDefaultMatchesChart(t *testing.T) {
	template, err := os.ReadFile(filepath.Join("..", "charts", "courier", "templates", "secure.yaml.tpl"))
	if err != nil {
		t.Fatalf("read secure template: %v", err)
	}
	if !strings.Contains(string(template), `default "`+defaultBrokerTokenReviewClusterRole+`"`) {
		t.Fatalf("secure.yaml.tpl must fall back to the operator default %q for the broker TokenReview ClusterRole", defaultBrokerTokenReviewClusterRole)
	}
	data, err := os.ReadFile(filepath.Join("..", "charts", "courier", "values.yaml"))
	if err != nil {
		t.Fatalf("read chart values: %v", err)
	}
	var values struct {
		Secure struct {
			BrokerTokenReviewClusterRole string `json:"brokerTokenReviewClusterRole"`
		} `json:"secure"`
		Ownership struct {
			Namespaces       []string `json:"namespaces"`
			LeaderElectionID string   `json:"leaderElectionID"`
		} `json:"ownership"`
	}
	if err := yaml.Unmarshal(data, &values); err != nil {
		t.Fatalf("parse chart values: %v", err)
	}
	if strings.TrimSpace(values.Secure.BrokerTokenReviewClusterRole) != "" {
		t.Fatal("chart default for secure.brokerTokenReviewClusterRole must stay empty so single releases keep the historical name")
	}
	if len(values.Ownership.Namespaces) != 0 || strings.TrimSpace(values.Ownership.LeaderElectionID) != "" {
		t.Fatal("chart defaults for ownership must stay empty so a single release keeps the backward-compatible boundary")
	}
}

// TestSkillBundleSourcesGateTheStartup pins the registration gate: a bundle
// source that could not be mounted into a run's pods fails manager startup
// explicitly, so the deployment learns about the collision before a run
// selects the bundle. Two bundles at one source path are such a collision.
func TestSkillBundleSourcesGateTheStartup(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "shared")
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "SKILL.md"), []byte("tour the repository first."), 0o644); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "bundles.yaml")
	document := "bundles:\n" +
		"  - name: repo-tour\n    source: " + source + "\n" +
		"  - name: repo-tour-copy\n    source: " + source + "\n"
	if err := os.WriteFile(path, []byte(document), 0o644); err != nil {
		t.Fatal(err)
	}
	registry, err := skills.Load(path)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	if err := validateSkillBundleRegistration(registry); err == nil {
		t.Fatal("two bundles at one source path must fail startup")
	}

	// A registry whose bundles sit at distinct paths is the ordinary
	// registration and must pass the gate.
	distinct := filepath.Join(root, "distinct")
	if err := os.MkdirAll(distinct, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(distinct, "SKILL.md"), []byte("tour the repository first."), 0o644); err != nil {
		t.Fatal(err)
	}
	document = "bundles:\n  - name: repo-tour\n    source: " + distinct + "\n"
	if err := os.WriteFile(path, []byte(document), 0o644); err != nil {
		t.Fatal(err)
	}
	registry, err = skills.Load(path)
	if err != nil {
		t.Fatalf("load registry: %v", err)
	}
	if err := validateSkillBundleRegistration(registry); err != nil {
		t.Fatalf("a distinct bundle source must pass the startup gate: %v", err)
	}
}

// The lane runtime image is deployment-authored, version-tracked by the
// chart: a binary-level default would make laneLaunchSpec's legacy fallback
// (an omitted value falls back to the harness image) unreachable (#721).
func TestBuildSecureControlPreservesLaneRuntimeImageEmptiness(t *testing.T) {
	registryFile := filepath.Join(t.TempDir(), "providers.json")
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := couriergithub.New("single-secret-token")
	if err != nil {
		t.Fatal(err)
	}
	// The observer seam satisfied the same way the passing startup tests do,
	// so the only variable under test is the lane runtime image itself.
	base := secureConfig{
		providersFile:  registryFile,
		runNamespace:   "runs",
		harnessImage:   "harness:test",
		observer:       couriergithub.Observer{Client: client},
		observerSecret: "forge-creds",
		restConfig:     &rest.Config{Host: "https://127.0.0.1:1"},
	}
	t.Run("omitted stays empty and preserves the harness fallback", func(t *testing.T) {
		control, err := buildSecureControl(base)
		if err != nil {
			t.Fatal(err)
		}
		if control.Config.LaneRuntimeImage != "" {
			t.Fatalf("LaneRuntimeImage = %q; an omitted value must stay empty so laneLaunchSpec falls back to the harness image", control.Config.LaneRuntimeImage)
		}
		if control.Config.HarnessImage != "harness:test" {
			t.Fatalf("HarnessImage = %q; the legacy fallback must survive", control.Config.HarnessImage)
		}
	})
	t.Run("explicitly configured passes through unchanged", func(t *testing.T) {
		configured := base
		configured.laneRuntimeImage = "harness-go:0.1.18"
		control, err := buildSecureControl(configured)
		if err != nil {
			t.Fatal(err)
		}
		if control.Config.LaneRuntimeImage != "harness-go:0.1.18" {
			t.Fatalf("LaneRuntimeImage = %q; an explicit value must pass through unchanged", control.Config.LaneRuntimeImage)
		}
	})
}

// TestBuildSecureControlPreservesControlImageEmptiness pins the control-image
// seam: an omitted --control-image stays empty so the control pod falls back
// to the harness image, and an explicit value passes through unchanged.
func TestBuildSecureControlPreservesControlImageEmptiness(t *testing.T) {
	registryFile := t.TempDir() + "/providers.json"
	providers := `{"providers":[{"name":"github","type":"github","endpoint":"https://api.github.com/","credentials":{"forge-api":{"secretName":"forge-creds","key":"token"}},"serves":["*"]}]}`
	if err := os.WriteFile(registryFile, []byte(providers), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := couriergithub.New("single-secret-token")
	if err != nil {
		t.Fatal(err)
	}
	base := secureConfig{
		providersFile:  registryFile,
		runNamespace:   "runs",
		harnessImage:   "harness:test",
		observer:       couriergithub.Observer{Client: client},
		observerSecret: "forge-creds",
		restConfig:     &rest.Config{Host: "https://127.0.0.1:1"},
	}
	t.Run("omitted stays empty and preserves the harness fallback", func(t *testing.T) {
		control, err := buildSecureControl(base)
		if err != nil {
			t.Fatal(err)
		}
		if control.Config.ControlImage != "" {
			t.Fatalf("ControlImage = %q; an omitted value must stay empty so the control pod falls back to the harness image", control.Config.ControlImage)
		}
	})
	t.Run("explicitly configured passes through unchanged", func(t *testing.T) {
		configured := base
		configured.controlImage = "harness-go:0.1.18"
		control, err := buildSecureControl(configured)
		if err != nil {
			t.Fatal(err)
		}
		if control.Config.ControlImage != "harness-go:0.1.18" {
			t.Fatalf("ControlImage = %q; an explicit value must pass through unchanged", control.Config.ControlImage)
		}
	})
}

// TestValidateCompletionAdvisoryFlags pins the #935 startup fail-fast: the
// advisory declaration is the harness's own vocabulary, and a mode without
// its decision model, its transport, or secure mode stops startup instead
// of parking runs later.
func TestValidateCompletionAdvisoryFlags(t *testing.T) {
	tests := []struct {
		name       string
		mode       string
		model      string
		gatewayURL string
		secureMode bool
		wantErr    string // substring required in the error; empty means no error
	}{
		{name: "default off needs nothing"},
		{name: "explicit off needs nothing", mode: "off"},
		{
			name:       "observe with model and gateway in secure mode",
			mode:       "observe",
			model:      "judge-model",
			gatewayURL: "http://gateway:4000/v1",
			secureMode: true,
		},
		{
			name:       "act with model and gateway in secure mode",
			mode:       "act",
			model:      "judge-model",
			gatewayURL: "http://gateway:4000/v1",
			secureMode: true,
		},
		{
			name:    "observe without a model",
			mode:    "observe",
			wantErr: "requires a decision model",
		},
		{
			name:    "act without a model",
			mode:    "act",
			wantErr: "requires a decision model",
		},
		{
			name:    "observe without secure mode",
			mode:    "observe",
			model:   "judge-model",
			wantErr: "requires --secure-mode",
		},
		{
			name:       "act without a gateway",
			mode:       "act",
			model:      "judge-model",
			secureMode: true,
			wantErr:    "requires --model-gateway-url",
		},
		{
			name:       "off with a model is contradictory",
			mode:       "off",
			model:      "judge-model",
			secureMode: true,
			wantErr:    "off but a decision model is configured",
		},
		{
			name:    "unknown mode",
			mode:    "shadow",
			model:   "judge-model",
			wantErr: "unknown completion advisory mode",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateCompletionAdvisoryFlags(test.mode, test.model, test.gatewayURL, test.secureMode)
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("validateCompletionAdvisoryFlags() error = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("validateCompletionAdvisoryFlags() error = %v, want it to contain %q", err, test.wantErr)
			}
		})
	}
}
