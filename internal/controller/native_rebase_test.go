package controller

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	courier "github.com/misospace/courier/api/v1alpha1"
	"github.com/misospace/courier/internal/forge"
	"github.com/misospace/courier/internal/source"
)

func TestPhaseForNativeResultRebaseNoChangeVerifies(t *testing.T) {
	if got := phaseForNativeResult(courier.ModeRebase, courier.NativeResultNoChange); got != courier.PhaseVerifying {
		t.Fatalf("phaseForNativeResult(rebase, no_change) = %q, want Verifying", got)
	}
}

func TestResolveAdmissionRebase(t *testing.T) {
	control, _ := secureControl(t)
	provider := &fakeAdmissionForge{
		repos: map[string]forge.Repository{
			"acme/widgets": {ID: "repo-1", Canonical: "Acme/Widgets", DefaultRef: "main"},
			"contrib/fork": {ID: "repo-2", Canonical: "Contrib/Fork", DefaultRef: "main"},
		},
		refs: map[string]forge.RefState{
			"Acme/Widgets:main": {Ref: "main", OID: "baseoid", Exists: true},
		},
		prs: []forge.PullRequest{{
			Number: 7, BaseRepo: "Acme/Widgets", BaseRef: "main", BaseSHA: "baseoid",
			HeadRepo: "contrib/fork", HeadRef: "patch-1", HeadSHA: "anchoroid",
		}},
	}
	control.Config.Providers = fakeProviderFactory(provider)
	run := secureRun("rebase")
	run.Spec.Mode = courier.ModeRebase
	_, policy, err := control.ResolveAdmission(context.Background(), run)
	if err != nil {
		t.Fatalf("ResolveAdmission: %v", err)
	}
	if policy.WorkRepo != "Contrib/Fork" || policy.WorkRef != "patch-1" {
		t.Fatalf("work identity = %q/%q", policy.WorkRepo, policy.WorkRef)
	}
	if policy.PRNumber != 7 || policy.HeadAnchorOID != "anchoroid" || policy.WorkOID != "anchoroid" {
		t.Fatalf("rebase anchors = %+v", policy)
	}
	if policy.WorkInitiallyAbsent {
		t.Fatal("a rebase head always exists")
	}
	if policy.SourceIssue != nil || len(policy.AcceptanceCriteria) > 0 || policy.AcceptanceCriteriaDigest != "" {
		t.Fatalf("a rebase run pins nothing: %+v", policy)
	}
}

func TestSecureControlInvocationRebaseAssistGating(t *testing.T) {
	for _, tc := range []struct {
		name       string
		assist     bool
		granted    bool
		wantAssist bool
	}{
		{name: "armed with grant", assist: true, granted: true, wantAssist: true},
		{name: "armed without grant", assist: true, granted: false, wantAssist: false},
		{name: "grant without deployment arm", assist: false, granted: true, wantAssist: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := rebaseGrantRun("dispatch")
			run.Namespace = "default"
			run.Status.PublicationPolicy = &courier.PublicationPolicy{
				RunUID:   string(run.UID),
				BaseRepo: "Acme/Widgets",
			}
			lane := &courier.LaneProfile{
				ObjectMeta: metav1.ObjectMeta{Name: "rebase-lane", Namespace: "default"},
				Spec:       courier.LaneProfileSpec{Roles: map[string]string{"coordinator": "test/model"}},
			}
			c := fake.NewClientBuilder().WithScheme(launcherScheme(t)).
				WithObjects(run, lane).Build()
			control := &SecureControl{
				Client: c,
				Sources: NewSourceRegistry(map[string]source.Adapter{
					"dispatch": rebaseGrantStub{granted: tc.granted},
				}),
				Config: SecureConfig{
					RebaseModelAssist:        tc.assist,
					RebaseAssistMaxFileBytes: 4096,
					RebaseAssistMaxDiffBytes: 2048,
				},
			}
			invocation, err := control.controlInvocation(context.Background(), run)
			if err != nil {
				t.Fatalf("controlInvocation: %v", err)
			}
			if invocation.RebaseModelAssist != tc.wantAssist {
				t.Fatalf("RebaseModelAssist = %v, want %v", invocation.RebaseModelAssist, tc.wantAssist)
			}
			if invocation.RebaseAssistMaxFileBytes != 4096 || invocation.RebaseAssistMaxDiffBytes != 2048 {
				t.Fatalf("bounds = %d/%d, want 4096/2048", invocation.RebaseAssistMaxFileBytes, invocation.RebaseAssistMaxDiffBytes)
			}
			if invocation.Repo != "Acme/Widgets" {
				t.Fatalf("invocation repo = %q, want the policy's canonical repository", invocation.Repo)
			}
		})
	}
}
