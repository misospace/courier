package source

import "testing"

// TestEscalatedResultIsInTheResultVocabulary pins the escalated outcome in
// the source-neutral result vocabulary (#930). It is its own result, never an
// alias of the failed or the blocked result: a lane transfer is neither a
// failed attempt nor a human park.
func TestEscalatedResultIsInTheResultVocabulary(t *testing.T) {
	if ResultEscalated != "escalated" {
		t.Fatalf("ResultEscalated = %q, want escalated", ResultEscalated)
	}
	for _, other := range []Result{ResultFailed, ResultBlocked, ResultBlockedExternal, ResultReady, ResultStarted, ResultCapacityExhausted} {
		if ResultEscalated == other {
			t.Fatalf("ResultEscalated = %q, want its own value", other)
		}
	}
}

func TestWorkItemSpecCarriesOpaqueIdentity(t *testing.T) {
	item := WorkItem{
		ID:   "dispatch-task/opaque-42",
		Mode: "resolve-issue",
		Repo: "acme/widgets",
		Ref:  42,
		Lane: "local",
	}

	got := item.Spec("dispatch")
	if got.WorkItemID != item.ID {
		t.Fatalf("WorkItem.Spec().WorkItemID = %q, want %q", got.WorkItemID, item.ID)
	}
	if got.Source != "dispatch" || got.Mode != item.Mode || got.Repo != item.Repo || got.Ref != item.Ref || got.Lane != item.Lane {
		t.Fatalf("WorkItem.Spec() did not preserve run identity: %#v", got)
	}
}
