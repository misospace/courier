package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadOutcomeOverBoundFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outcome.json")
	body := `{"outcome":"changes","evidence":"` + strings.Repeat("x", maxOutcomeBytes) + `"}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	decl, declared, err := readOutcome(path)
	if err == nil {
		t.Fatal("readOutcome err = nil, want the over-bound declaration refused")
	}
	if !declared {
		t.Fatal("declared = false, want true for a file that exists but exceeds the bound")
	}
	if decl.Outcome != "" {
		t.Fatalf("declaration = %#v, want zero for an over-bound file", decl)
	}
}

func TestReadOutcomeSmallFileParses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outcome.json")
	body := `{"outcome":"no_change_needed","evidence":"already done"}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	decl, declared, err := readOutcome(path)
	if err != nil || !declared {
		t.Fatalf("readOutcome = (%v, %v), want the small declaration to parse", declared, err)
	}
	if decl.Outcome != outcomeNoChangeNeeded || decl.Evidence != "already done" {
		t.Fatalf("declaration = %#v", decl)
	}
}
