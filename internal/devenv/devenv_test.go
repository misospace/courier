package devenv

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestCompare(t *testing.T) {
	configA := []byte("[tools]\nnode = '22'\n")
	configB := []byte("[tools]\nnode = '24'\n")
	lockA := []byte("lock-a")
	lockB := []byte("lock-b")

	tests := []struct {
		name string
		base Files
		head Files
		want State
	}{
		{"absent head", Files{Config: configA, HasConfig: true, ConfigRegular: true}, Files{}, StateAbsent},
		{
			"identical",
			Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true},
			Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true},
			StateApproved,
		},
		{"config differs", Files{Config: configA, HasConfig: true, ConfigRegular: true}, Files{Config: configB, HasConfig: true, ConfigRegular: true}, StateModified},
		{"lock present only at head", Files{Config: configA, HasConfig: true, ConfigRegular: true}, Files{Config: configA, HasConfig: true, Lock: lockB, HasLock: true, ConfigRegular: true, LockRegular: true}, StateModified},
		{"lock present only at base", Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true}, Files{Config: configA, HasConfig: true, ConfigRegular: true}, StateModified},
		{"lock bytes differ", Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true}, Files{Config: configA, HasConfig: true, Lock: lockB, HasLock: true, ConfigRegular: true, LockRegular: true}, StateModified},
		{"absent base", Files{}, Files{Config: configA, HasConfig: true, ConfigRegular: true}, StateModified},
		{"config symlink at base", Files{Config: configA, HasConfig: true, ConfigRegular: false}, Files{Config: configA, HasConfig: true, ConfigRegular: true}, StateModified},
		{"config symlink at head", Files{Config: configA, HasConfig: true, ConfigRegular: true}, Files{Config: configA, HasConfig: true, ConfigRegular: false}, StateModified},
		{"lock symlink at base", Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: false}, Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true}, StateModified},
		{"lock symlink at head", Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: true}, Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true, LockRegular: false}, StateModified},
		{
			"regularity unprovable",
			Files{Config: configA, HasConfig: true},
			Files{Config: configA, HasConfig: true},
			StateModified,
		},
		// The contract is the config PLUS a committed lockfile (#414). A
		// config whose lock is absent at both revisions is a half-present
		// contract, not a repository without one: approving it would run an
		// unpinned bootstrap, so it fails closed exactly like a modified one.
		{
			"identical without a lock",
			Files{Config: configA, HasConfig: true, ConfigRegular: true},
			Files{Config: configA, HasConfig: true, ConfigRegular: true},
			StateModified,
		},
		{
			"lock unprovable at both revisions",
			Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true},
			Files{Config: configA, HasConfig: true, Lock: lockA, HasLock: true, ConfigRegular: true},
			StateModified,
		},
	}
	for _, tt := range tests {
		if got := Compare(tt.base, tt.head); got != tt.want {
			t.Errorf("%s: Compare = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestMergeEnv(t *testing.T) {
	base := []string{"A=1", "B=2", "C=3"}
	snapshot := append([]string(nil), base...)
	delta := []string{"B=9", "D=4", "B=8", "GIT_IDENTITY=x", "COURIER_MODEL=y", "LD_PRELOAD=z"}

	merged := MergeEnv(base, delta)
	want := []string{"A=1", "B=8", "C=3", "D=4"}
	if !equalStrings(merged, want) {
		t.Errorf("MergeEnv = %q, want %q", merged, want)
	}
	if !equalStrings(base, snapshot) {
		t.Errorf("base mutated: %q", base)
	}

	// Delta keys absent from base keep delta order; protected keys vanish
	// rather than failing the merge.
	merged = MergeEnv([]string{"KEEP=1"}, delta)
	want = []string{"KEEP=1", "B=8", "D=4"}
	if !equalStrings(merged, want) {
		t.Errorf("MergeEnv = %q, want %q", merged, want)
	}

	if got := MergeEnv(nil, nil); len(got) != 0 {
		t.Errorf("MergeEnv(nil, nil) = %q, want empty", got)
	}

	// A duplicated base name resolves by its last occurrence: exec.Cmd uses
	// the last entry for a repeated name, so a stale duplicate must never
	// override the delta's replacement.
	merged = MergeEnv([]string{"PATH=/stale", "KEEP=1", "PATH=/dup"}, []string{"PATH=/mise"})
	want = []string{"KEEP=1", "PATH=/mise"}
	if !equalStrings(merged, want) {
		t.Errorf("MergeEnv with duplicate base name = %q, want %q", merged, want)
	}
}

// fakeEntry is one path at one revision in the fake read's fixture: data,
// regularity, and presence, or err for a real read failure.
type fakeEntry struct {
	data    []byte
	regular bool
	present bool
	err     error
}

// fakeRead builds a BlobRead over a revision→path→entry fixture. A revision
// or path missing from the fixture is a read error, never absence: absence
// must be stated explicitly with present=false, mirroring the hardened read
// contract.
func fakeRead(entries map[string]map[string]fakeEntry) BlobRead {
	return func(_ context.Context, revision, path string) ([]byte, bool, bool, error) {
		paths, ok := entries[revision]
		if !ok {
			return nil, false, false, errors.New("unreadable revision")
		}
		entry, ok := paths[path]
		if !ok {
			return nil, false, false, errors.New("unreadable path")
		}
		return entry.data, entry.regular, entry.present, entry.err
	}
}

// contractConfig is the fixed plain contract fixture: config bytes with no
// bootstrap-task parsing involved — the comparison is the approval gate,
// and what executes is the base revision's bytes.
func contractConfig() []byte {
	return []byte("[tools]\ngo = '1.27'\n")
}

func TestClassify(t *testing.T) {
	config := contractConfig()
	lock := []byte("lock\n")

	tests := []struct {
		name      string
		entries   map[string]map[string]fakeEntry
		want      State
		wantError bool
	}{
		{
			name: "approved end to end",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
			},
			want: StateApproved,
		},
		{
			name: "absent contract at head",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {present: false}, LockPath: {present: false}},
			},
			want: StateAbsent,
		},
		{
			name: "config symlink at base",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
			},
			want: StateModified,
		},
		{
			name: "config symlink at head",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {data: config, present: true}, LockPath: {data: lock, regular: true, present: true}},
			},
			want: StateModified,
		},
		{
			name: "read error on the config",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {err: errors.New("object read failed")}, LockPath: {data: lock, regular: true, present: true}},
			},
			wantError: true,
		},
		{
			name: "read error on the lock",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {data: lock, regular: true, present: true}},
				"head": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {err: errors.New("object read failed")}},
			},
			wantError: true,
		},
		{
			// The unpinned-bootstrap hole, end to end through the read: a
			// lockless repo is not a repository without a contract, and it
			// must not reach StateApproved.
			name: "config committed without a lock",
			entries: map[string]map[string]fakeEntry{
				"base": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {present: false}},
				"head": {ConfigPath: {data: config, regular: true, present: true}, LockPath: {present: false}},
			},
			want: StateModified,
		},
	}
	for _, tt := range tests {
		state, err := Classify(context.Background(), fakeRead(tt.entries), "base", "head")
		if tt.wantError {
			if err == nil {
				t.Errorf("%s: Classify error = nil, want an error", tt.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: Classify error = %v", tt.name, err)
			continue
		}
		if state != tt.want {
			t.Errorf("%s: Classify = %q, want %q", tt.name, state, tt.want)
		}
	}
}

func TestParseEnvCapture(t *testing.T) {
	capture := "PATH=/fake/shims\x00BOOT_BASE=changed\x00BOOTSTRAP_NEW=1\x00" +
		"GIT_CONFIG_COUNT=9\x00COURIER_MODEL=evil\x00KEEP=1\x00"
	base := []string{"PATH=/old", "BOOT_BASE=orig", "KEEP=1", "IFSPAIR=not-a-pair"}

	delta, keys, err := ParseEnvCapture(capture, base)
	if err != nil {
		t.Fatalf("ParseEnvCapture: %v", err)
	}
	wantDelta := []string{"PATH=/fake/shims", "BOOT_BASE=changed", "BOOTSTRAP_NEW=1"}
	if !equalStrings(delta, wantDelta) {
		t.Errorf("delta = %q, want %q", delta, wantDelta)
	}
	wantKeys := []string{"BOOTSTRAP_NEW", "BOOT_BASE", "PATH"}
	if !equalStrings(keys, wantKeys) {
		t.Errorf("keys = %q, want %q", keys, wantKeys)
	}

	if _, _, err := ParseEnvCapture("", base); err == nil {
		t.Error("empty capture passed without error")
	}
	if _, _, err := ParseEnvCapture("PATH=/fake/shims", base); err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Errorf("truncated capture error = %v, want the truncated-capture failure", err)
	}
	if _, _, err := ParseEnvCapture("PATH=/fake/shims\x00NOTAPAIR\x00", base); !errors.Is(err, errMalformedEnvCapture) {
		t.Errorf("malformed record error = %v, want errMalformedEnvCapture", err)
	}
	if _, _, err := ParseEnvCapture("PATH=/fake/shims\x00COURIER_X=1\x00", base); err != nil {
		t.Errorf("protected-only delta must parse: %v", err)
	}
}

// TestBootstrapAndEnvCaptureScripts pins the executed-bytes-by-construction
// scripts: each materializes the approved base revision from the git object
// store, proves the materialization happened, and runs only inside it —
// never in the head working tree. The only interpolated value is the
// validated, single-quoted base OID.
func TestBootstrapAndEnvCaptureScripts(t *testing.T) {
	const oid = "0123456789abcdef0123456789abcdef01234567"
	bootstrap, err := BootstrapScript(oid)
	if err != nil {
		t.Fatalf("BootstrapScript: %v", err)
	}
	for _, want := range []string{
		"base='" + oid + "'",
		`workspace="$(pwd)"`,
		"git archive --format=tar -o \"$archive\" \"$base\"",
		"tar -xf \"$archive\" -C \"$src\"",
		"test -f \"$src/" + ConfigPath + "\"",
		"cd \"$src\"",
		"mise run bootstrap",
		"courier-mise-path=",
		"mise ls --current --installed --local --no-header",
		// The hermetic toolchain wiring (#797) runs before mise resolves
		// tools, and the diagnostics report what it wired.
		`toolchain="${COURIER_MISE_TOOLCHAIN_DIR:-` + DefaultToolchainDir + `}"`,
		"MISE_OFFLINE=true\n",
		"export MISE_OFFLINE\n",
		// The overlay leaves the mutable mise entries absent instead of
		// symlinking them onto the root-owned bake, so mise recreates them
		// writable in the overlay (#1185).
		"shims|command-wrappers|downloads) continue ;;\n",
		// The state dir rides the same writable overlay: the image bake runs
		// mise as root with the task user's HOME, leaving the trusted-configs
		// registry root-owned — a task user's trust write there is refused
		// EACCES and the bootstrap dies behind an opaque exit 1.
		"XDG_STATE_HOME=\"$cache_root/state\"\n",
		"export XDG_STATE_HOME\n",
		"courier-mise-toolchain=",
		"courier-mise-offline=",
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("BootstrapScript = %q, want it to contain %q", bootstrap, want)
		}
	}
	// The trusted diagnostics are emitted exactly once, from the EXIT trap
	// after the bootstrap run, so the terminal emission is last in the
	// captured stdout tail on success and on every failure path. The
	// repository-local bin/ transfer (#446 review) runs only after a
	// successful bootstrap and before the trap deletes the materialization.
	if strings.Count(bootstrap, "courier_diag || true") != 1 ||
		!strings.Contains(bootstrap, `trap 'rc=$?; courier_diag || true; rm -rf "$src" "$archive" "$cache_tmp" || true; exit "$rc"' EXIT`) ||
		!strings.Contains(bootstrap, "mise run bootstrap\nif [ -d \"$src/bin\" ]; then\n  mkdir -p \"$workspace/bin\"\n  cp -a \"$src/bin/.\" \"$workspace/bin/\"\nfi\n") ||
		!strings.HasSuffix(bootstrap, "fi\n") {
		t.Errorf("BootstrapScript = %q, want a single terminal EXIT-trap emission, and a post-bootstrap bin/ transfer as the final statement", bootstrap)
	}

	capture, err := EnvCaptureScript(oid)
	if err != nil {
		t.Fatalf("EnvCaptureScript: %v", err)
	}
	for _, want := range []string{
		"base='" + oid + "'",
		"git archive --format=tar -o \"$archive\" \"$base\"",
		"tar -xf \"$archive\" -C \"$src\"",
		"test -f \"$src/" + ConfigPath + "\"",
		"cd \"$src\"",
		"mise x -- env -0 > \"$capture\"",
		"test \"$size\" -le " + strconv.Itoa(MaxCaptureBytes),
		"cat \"$capture\"",
		// The capture wires the same hermetic toolchain contract before
		// mise resolves the activated environment (#797).
		`toolchain="${COURIER_MISE_TOOLCHAIN_DIR:-` + DefaultToolchainDir + `}"`,
		"export MISE_OFFLINE\n",
	} {
		if !strings.Contains(capture, want) {
			t.Errorf("EnvCaptureScript = %q, want it to contain %q", capture, want)
		}
	}
}

// TestScriptsRejectInvalidBaseOID pins the fail-closed validation: only a
// bare lowercase hex git object ID (40 or 64 characters) may be
// interpolated into a task script — anything else, including quote and
// shell metacharacters, errors before dispatch for both functions.
func TestScriptsRejectInvalidBaseOID(t *testing.T) {
	invalid := []string{
		"",
		"refs/heads/main",
		"HEAD",
		"0123456789abcdef0123456789abcdef0123456",   // 39 chars
		"0123456789abcdef0123456789abcdef012345678", // 41 chars
		strings.Repeat("a", 39) + "G",               // non-hex
		"0123456789ABCDEF0123456789ABCDEF01234567",  // uppercase
		"'; rm -rf / #",
		"$(rm -rf /)",
		"`rm -rf /`",
		"0123456789abcdef0123456789abcdef01234567 ",
		" 0123456789abcdef0123456789abcdef01234567",
		"0123456789abcdef0123456789abcdef0123456\n",
		strings.Repeat("a", 64)[:63] + "g", // 64 chars, non-hex tail
	}
	for _, oid := range invalid {
		if script, err := BootstrapScript(oid); err == nil {
			t.Errorf("BootstrapScript(%q) = %q, want an error", oid, script)
		}
		if script, err := EnvCaptureScript(oid); err == nil {
			t.Errorf("EnvCaptureScript(%q) = %q, want an error", oid, script)
		}
	}
	for _, oid := range []string{
		"0123456789abcdef0123456789abcdef01234567",
		strings.Repeat("a", 64),
	} {
		if _, err := BootstrapScript(oid); err != nil {
			t.Errorf("BootstrapScript(%q) error = %v, want nil", oid, err)
		}
		if _, err := EnvCaptureScript(oid); err != nil {
			t.Errorf("EnvCaptureScript(%q) error = %v, want nil", oid, err)
		}
	}
}

func TestParseBootstrapDiagnostics(t *testing.T) {
	stdout := "mise 2024.x installed\ncourier-mise-path=/usr/bin/mise\n" +
		"courier-mise-version=2024.10.0\ncourier-mise-data-dir=/data/mise\n" +
		"courier-mise-toolchain=/usr/local/share/courier/mise-data\n" +
		"courier-mise-offline=true\n" +
		"courier-unknown=noise\nnot-a-diagnostic\n"
	want := map[string]string{
		"courier-mise-path":      "/usr/bin/mise",
		"courier-mise-version":   "2024.10.0",
		"courier-mise-data-dir":  "/data/mise",
		"courier-mise-toolchain": "/usr/local/share/courier/mise-data",
		"courier-mise-offline":   "true",
	}
	if got := ParseBootstrapDiagnostics(stdout); !reflect.DeepEqual(got, want) {
		t.Errorf("ParseBootstrapDiagnostics = %v, want %v", got, want)
	}

	if got := ParseBootstrapDiagnostics("no diagnostics here\n"); len(got) != 0 {
		t.Errorf("ParseBootstrapDiagnostics = %v, want empty", got)
	}
	if got := ParseBootstrapDiagnostics(""); len(got) != 0 {
		t.Errorf("ParseBootstrapDiagnostics(\"\") = %v, want empty", got)
	}

	// An overlong value is dropped, never truncated; exactly at the bound it
	// is kept.
	overlong := "courier-mise-version=" + strings.Repeat("x", 301) + "\n"
	if got := ParseBootstrapDiagnostics(overlong); len(got) != 0 {
		t.Errorf("overlong value parsed = %v, want dropped", got)
	}
	atBound := "courier-mise-version=" + strings.Repeat("x", 300) + "\n"
	if got := ParseBootstrapDiagnostics(atBound); len(got) != 1 {
		t.Errorf("value at the bound parsed = %v, want kept", got)
	}

	// Control characters and non-ASCII are dropped: receipt text only.
	if got := ParseBootstrapDiagnostics("courier-mise-path=/usr/bin/m\x01ise\n"); len(got) != 0 {
		t.Errorf("control-character value parsed = %v, want dropped", got)
	}
	if got := ParseBootstrapDiagnostics("courier-mise-path=/usr/bin/mis\u00e9\n"); len(got) != 0 {
		t.Errorf("non-ASCII value parsed = %v, want dropped", got)
	}

	// Last valid occurrence wins: the script emits its trusted diagnostics
	// once, from its EXIT trap after everything else it could ever run, so
	// a spoofed repo-controlled line cannot override the trusted terminal
	// emission.
	spoofed := "courier-mise-path=/evil\n" +
		"courier-mise-version=0.0.0-evil\n" +
		"courier-mise-path=/usr/bin/mise\n" +
		"courier-mise-version=2024.10.0\n"
	wantTrusted := map[string]string{
		"courier-mise-path":    "/usr/bin/mise",
		"courier-mise-version": "2024.10.0",
	}
	if got := ParseBootstrapDiagnostics(spoofed); !reflect.DeepEqual(got, wantTrusted) {
		t.Errorf("spoofed diagnostics = %v, want the trusted terminal values %v", got, wantTrusted)
	}

	// Tools are deduped by name (first occurrence wins) and sorted by name.
	if got, want := ParseBootstrapDiagnostics("courier-mise-tools=helm@4.3.3, go@1.27.5, go@1.0.0\n"), map[string]string{"courier-mise-tools": "go@1.27.5, helm@4.3.3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("tools diagnostics = %v, want %v", got, want)
	}
	// A later valid tools line replaces an earlier one; a later invalid
	// line clears an earlier valid one: the trusted terminal emission is
	// authoritative for tools.
	if got := ParseBootstrapDiagnostics("courier-mise-tools=evil@0.0.0\ncourier-mise-tools=go@1.27.5\n"); got["courier-mise-tools"] != "go@1.27.5" {
		t.Errorf("later valid tools line = %v, want go@1.27.5", got)
	}
	if _, ok := ParseBootstrapDiagnostics("courier-mise-tools=go@1.27.5\ncourier-mise-tools=bad!\n")["courier-mise-tools"]; ok {
		t.Errorf("later invalid tools line did not clear earlier valid one")
	}
	if _, ok := ParseBootstrapDiagnostics("courier-mise-tools=go@1.27.5\ncourier-mise-tools=\n")["courier-mise-tools"]; ok {
		t.Errorf("empty terminal tools line did not clear earlier valid one")
	}
	// Scoped names split at the last "@": deduped and sorted by the
	// scoped name, first occurrence wins.
	if got, want := ParseBootstrapDiagnostics("courier-mise-tools=npm:@biomejs/biome@1.2.3, go@1.27.5, npm:@biomejs/biome@9.9.9, helm@4.3.3\n"), map[string]string{"courier-mise-tools": "go@1.27.5, helm@4.3.3, npm:@biomejs/biome@1.2.3"}; !reflect.DeepEqual(got, want) {
		t.Errorf("scoped tools diagnostics = %v, want %v", got, want)
	}
	if got := ParseBootstrapDiagnostics("courier-mise-tools=go@1@2\n"); got["courier-mise-tools"] != "go@1@2" {
		t.Errorf("go@1@2 tools diagnostic = %v, want go@1@2 (name go@1, version 2)", got)
	}
	// Any malformed entry drops the whole tools diagnostic.
	for _, bad := range []string{"go@1.27.5, bad!", "go@@", "@1.0", "@1.27.5", "go@", "go@1.27.5, helm", "go @1.27.5", "go@1/2", "go@1:2", "go@1~2"} {
		if got := ParseBootstrapDiagnostics("courier-mise-tools=" + bad + "\n"); len(got) != 0 {
			t.Errorf("malformed tools value %q parsed = %v, want dropped", bad, got)
		}
	}
	// Over the tools bound the value is dropped; exactly at it is kept.
	if got := ParseBootstrapDiagnostics("courier-mise-tools=" + strings.Repeat("go@1.27.5, ", 200) + "\n"); len(got) != 0 {
		t.Errorf("overlong tools value parsed = %v, want dropped", got)
	}
	if got := ParseBootstrapDiagnostics("courier-mise-tools=go@" + strings.Repeat("1", 2045) + "\n"); len(got) != 1 {
		t.Errorf("tools value at the bound parsed = %v, want kept", got)
	}
	// Non-ASCII tools values are dropped.
	if got := ParseBootstrapDiagnostics("courier-mise-tools=g\u00f6@1.27.5\n"); len(got) != 0 {
		t.Errorf("non-ASCII tools value parsed = %v, want dropped", got)
	}
	if got := ParseBootstrapDiagnostics("courier-mise-tools=\n"); len(got) != 0 {
		t.Errorf("empty tools value parsed = %v, want dropped", got)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// scriptToolsRequired reports whether every external tool the scripts rely
// on is present in this environment; a missing tool skips the real
// execution tests rather than faking their outcome.
func scriptToolsRequired() error {
	for _, bin := range []string{"sh", "git", "tar", "mktemp"} {
		if _, err := exec.LookPath(bin); err != nil {
			return err
		}
	}
	return nil
}

// baseRepoWithContract builds a real git repository whose base commit
// carries the contract file, and returns the repo directory and the base
// commit's OID — the materialization the scripts must perform.
func baseRepoWithContract(t *testing.T) (string, string) {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(filepath.Join(repo, ".mise"), 0o755); err != nil {
		t.Fatal(err)
	}
	config := "[tasks.bootstrap]\nrun = 'echo bootstrap-ran > marker.txt'\n"
	if err := os.WriteFile(filepath.Join(repo, ".mise", "config.toml"), []byte(config), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=courier", "GIT_AUTHOR_EMAIL=courier@invalid",
			"GIT_COMMITTER_NAME=courier", "GIT_COMMITTER_EMAIL=courier@invalid",
			"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
			"HOME="+repo,
		)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, stderr.String())
		}
	}
	run("init", "-q", repo)
	run("add", ".mise/config.toml")
	run("commit", "-q", "-m", "base: contract")
	oid, err := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatalf("rev-parse HEAD: %v", err)
	}
	return repo, strings.TrimSpace(string(oid))
}

// miseStandIn writes the scripted mise stand-in (the cmd/courier-executor
// fixture idiom): it answers --version, runs the bootstrap task as a
// marker print, and emits NUL-separated environment records — oversize
// when asked — so the scripts are exercised against a real shell without a
// real mise.
func miseStandIn(t *testing.T, dir, envPayload string) string {
	t.Helper()
	bin := filepath.Join(dir, "mise-bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" +
		"case \"$1\" in\n" +
		"  --version) printf 'mise 2024.10.29 (stand-in)\\n' ;;\n" +
		"  ls) printf 'go 1.27.5 /some/config.toml 1.27.5\\nhelm 4.3.3 /some/config.toml 4.3.3\\n' ;;\n" +
		"  run) printf 'bootstrap-ran\\n' ;;\n" +
		"  x) printf 'MISE_STANDIN=active\\000MISE_STANDIN_TWO=2\\000" + envPayload + "' ;;\n" +
		"  *) printf 'unexpected mise invocation: %s\\n' \"$*\" >&2; exit 64 ;;\n" +
		"esac\n"
	path := filepath.Join(bin, "mise")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// runScript executes one generated task script the way the worker would:
// `sh -c` with the repo as the working directory and the stand-in's bin
// directory on PATH, with TMPDIR pointed at a scratch dir the test
// controls so the EXIT trap's cleanup is observable.
func runScript(t *testing.T, script, repo, binDir, scratch string) (string, error) {
	t.Helper()
	return runScriptEnv(t, script, repo, binDir, scratch)
}

// runScriptEnv is runScript with extra environment the test controls
// (deployment-supplied values like COURIER_MISE_TOOLCHAIN_DIR). Mise's own
// variables are scrubbed from the inherited environment first, so the
// scripts are exercised against a mise-neutral base whatever environment the
// coordinator process itself carries.
func runScriptEnv(t *testing.T, script, repo, binDir, scratch string, extra ...string) (string, error) {
	t.Helper()
	base := os.Environ()[:0:0]
	for _, kv := range os.Environ() {
		name, _, ok := strings.Cut(kv, "=")
		if ok && (strings.HasPrefix(name, "MISE_") || name == ToolchainDirEnv) {
			continue
		}
		base = append(base, kv)
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Dir = repo
	cmd.Env = append(append(base,
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"TMPDIR="+scratch,
	), extra...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			t.Logf("script stderr: %s", stderr.String())
			return stdout.String(), exitErr
		}
		t.Fatalf("sh -c: %v", err)
	}
	return stdout.String(), nil
}

// bakedToolchainDir writes a stand-in for the worker image's baked toolchain
// contract: a mise data-dir shape with one installed tool and the shims farm
// the real bake leaves behind, so the hermetic wiring has entries to symlink.
// The shims dir is mode 0555: the image bake owns it as root, so the runtime
// UID cannot write into it (#1185), and the wiring must not symlink it.
func bakedToolchainDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "mise-data")
	tool := filepath.Join(dir, "installs", "go", "1.27.3", "bin")
	if err := os.MkdirAll(tool, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tool, "go"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	shims := filepath.Join(dir, "shims")
	if err := os.MkdirAll(shims, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shims, 0o555); err != nil {
		t.Fatal(err)
	}
	return dir
}

// offlineEchoStandIn is the mise stand-in for the hermetic-wiring tests: it
// reports the environment the wiring left for mise to see, and — while the
// script is still running, because the EXIT trap removes a temp-fallback
// overlay before the test could inspect it — the entries of the wired data
// dir with their symlink targets (`overlay=<target>`, or the entry path
// itself when it is not a symlink). It also simulates the reshim write mise
// performs at task time — staging a temp dir inside the data dir's shims
// farm — so a wiring that symlinks the read-only baked shims into the
// overlay fails exactly like the real EACCES did (#1185).
func offlineEchoStandIn(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "mise-bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	script := "#!/bin/sh\n" +
		"stage_shims() {\n" +
		"  [ -n \"${MISE_DATA_DIR:-}\" ] || return 0\n" +
		"  mkdir -p \"$MISE_DATA_DIR/shims\" 2>/dev/null || {\n" +
		"    printf 'failed to create shim staging directory in %s\\n' \"$MISE_DATA_DIR/shims\" >&2\n" +
		"    exit 1\n" +
		"  }\n" +
		"  stage=\"$(mktemp -d \"$MISE_DATA_DIR/shims/.mise-shims-stage-XXXXXX\" 2>/dev/null)\" || {\n" +
		"    printf 'failed to create shim staging directory in %s\\n' \"$MISE_DATA_DIR/shims\" >&2\n" +
		"    exit 1\n" +
		"  }\n" +
		"  rmdir \"$stage\" 2>/dev/null || true\n" +
		"}\n" +
		"case \"$1\" in\n" +
		"  --version) printf 'mise 2024.10.29 (stand-in)\\n' ;;\n" +
		"  ls) : ;;\n" +
		"  run) printf 'offline=%s\\n' \"${MISE_OFFLINE:-unset}\"; printf 'data=%s\\n' \"${MISE_DATA_DIR:-unset}\"; \\\n" +
		"    if [ -n \"${MISE_DATA_DIR:-}\" ] && [ -d \"$MISE_DATA_DIR\" ]; then \\\n" +
		"      for entry in \"$MISE_DATA_DIR\"/*; do \\\n" +
		"        [ -e \"$entry\" ] || continue; \\\n" +
		"        printf 'overlay=%s\\n' \"$(readlink \"$entry\" || printf '%s' \"$entry\")\"; \\\n" +
		"      done; \\\n" +
		"    fi; \\\n" +
		"    stage_shims; \\\n" +
		"    printf 'bootstrap-ran\\n' ;;\n" +
		"  x) stage_shims; printf 'MISE_OFFLINE_SEEN=%s\\000MISE_DATA_DIR_SEEN=%s\\000' \"${MISE_OFFLINE:-unset}\" \"${MISE_DATA_DIR:-unset}\" ;;\n" +
		"  *) printf 'unexpected mise invocation: %s\\n' \"$*\" >&2; exit 64 ;;\n" +
		"esac\n"
	path := filepath.Join(bin, "mise")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// TestScriptsExecuteForReal drives both generated task scripts against a
// real git repository, a real shell, and a scripted mise stand-in: the
// bootstrap script materializes the base, runs the contract, emits its
// trusted diagnostics last, and cleans the materialization through its
// EXIT trap; the capture script emits the NUL record stream; an oversized
// capture and an absent base object both fail closed.
func TestScriptsExecuteForReal(t *testing.T) {
	if err := scriptToolsRequired(); err != nil {
		t.Skipf("script execution tools unavailable: %v", err)
	}
	repo, baseOID := baseRepoWithContract(t)

	t.Run("bootstrap materializes, runs, and cleans up", func(t *testing.T) {
		binDir := miseStandIn(t, t.TempDir(), "")
		scratch := filepath.Join(t.TempDir(), "tmp")
		if err := os.MkdirAll(scratch, 0o755); err != nil {
			t.Fatal(err)
		}
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScript(t, script, repo, binDir, scratch)
		if runErr != nil {
			t.Fatalf("bootstrap script failed: %v", runErr)
		}
		for _, key := range []string{"courier-mise-path=", "courier-mise-version=", "courier-mise-data-dir="} {
			if !strings.Contains(stdout, key) {
				t.Errorf("bootstrap stdout missing diagnostic %q:\n%s", key, stdout)
			}
		}
		if !strings.Contains(stdout, "bootstrap-ran") {
			t.Errorf("bootstrap stdout missing the contract's own marker:\n%s", stdout)
		}
		// The trusted terminal emission is last: whatever the run printed,
		// the diag lines follow it in the captured tail.
		if idx := strings.LastIndex(stdout, "courier-mise-path="); idx != -1 && idx < strings.Index(stdout, "bootstrap-ran") {
			t.Errorf("trusted diagnostics are not terminal in the captured stdout:\n%s", stdout)
		}
		if !strings.Contains(stdout, "courier-mise-tools=go@1.27.5, helm@4.3.3\n") {
			t.Errorf("bootstrap stdout missing the tools diagnostic:\n%s", stdout)
		}
		if idx := strings.LastIndex(stdout, "courier-mise-tools="); idx != -1 && !strings.HasSuffix(strings.TrimSpace(stdout), "courier-mise-tools=go@1.27.5, helm@4.3.3") {
			t.Errorf("tools diagnostic is not terminal in the captured stdout:\n%s", stdout)
		}
		if got := ParseBootstrapDiagnostics(stdout); got["courier-mise-tools"] != "go@1.27.5, helm@4.3.3" {
			t.Errorf("parsed tools diagnostic = %q, want go@1.27.5, helm@4.3.3", got["courier-mise-tools"])
		}
		// The trap's rm -rf removed the materialized directory: the test's
		// own TMPDIR is empty after the run.
		entries, err := os.ReadDir(scratch)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("materialization survived the EXIT trap: %v", entries)
		}
	})

	t.Run("env capture emits the NUL record stream", func(t *testing.T) {
		binDir := miseStandIn(t, t.TempDir(), "")
		script, err := EnvCaptureScript(baseOID)
		if err != nil {
			t.Fatalf("EnvCaptureScript: %v", err)
		}
		stdout, runErr := runScript(t, script, repo, binDir, t.TempDir())
		if runErr != nil {
			t.Fatalf("capture script failed: %v", runErr)
		}
		want := "MISE_STANDIN=active\x00MISE_STANDIN_TWO=2\x00"
		if stdout != want {
			t.Errorf("capture stdout = %q, want the NUL record stream %q", stdout, want)
		}
	})

	t.Run("baked toolchain wires mise offline", func(t *testing.T) {
		baked := bakedToolchainDir(t)
		// The overlay lives on the writable toolchain-cache volume when one
		// is mounted: clear any stale overlay from an earlier run so this
		// run's wiring is the one under test (a production pod's emptyDir is
		// per-pod, so production never sees a reused overlay). Best-effort:
		// a stale overlay this test cannot remove must not fail the test.
		_ = os.RemoveAll("/courier-toolchain-cache/mise-data")
		binDir := offlineEchoStandIn(t, t.TempDir())
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScriptEnv(t, script, repo, binDir, t.TempDir(),
			"COURIER_MISE_TOOLCHAIN_DIR="+baked)
		if runErr != nil {
			t.Fatalf("bootstrap script failed: %v", runErr)
		}
		if !strings.Contains(stdout, "offline=true\n") {
			t.Errorf("bootstrap stdout missing offline=true: %s", stdout)
		}
		// The writable overlay lives outside the baked dir and symlinks the
		// baked read-only entries, so mise reads the baked installs without
		// the image layer ever being written. The stand-in reports the
		// overlay's entries while the script runs — the EXIT trap removes a
		// temp-fallback overlay before the test could read it from disk.
		var dataDir string
		for _, line := range strings.Split(stdout, "\n") {
			if data, ok := strings.CutPrefix(line, "data="); ok && data != "unset" {
				dataDir = data
			}
		}
		if dataDir == "" {
			t.Fatalf("bootstrap stdout missing the wired MISE_DATA_DIR: %s", stdout)
		}
		if strings.HasPrefix(dataDir, baked) {
			t.Errorf("MISE_DATA_DIR = %q, want a writable overlay, not the baked dir itself", dataDir)
		}
		symlinked := map[string]bool{}
		for _, line := range strings.Split(stdout, "\n") {
			if target, ok := strings.CutPrefix(line, "overlay="); ok {
				symlinked[target] = true
			}
		}
		if !symlinked[filepath.Join(baked, "installs")] {
			t.Errorf("wired data dir entries %v do not symlink the baked installs %q", symlinked, filepath.Join(baked, "installs"))
		}
		// The mutable entries are not symlinked: the baked shims farm is
		// root-owned in the image, and a symlink into it redirects mise's
		// reshim writes into the image layer, where they die EACCES (#1185).
		// The stand-in's staging simulation fails the run on that symlink;
		// pin the absent target too, so the regression names itself.
		if symlinked[filepath.Join(baked, "shims")] {
			t.Errorf("wired data dir symlinks the baked shims %q; the overlay must leave the shims farm for mise to recreate writable (#1185)", filepath.Join(baked, "shims"))
		}
		// The trusted diagnostics report the wiring.
		if !strings.Contains(stdout, "courier-mise-toolchain="+baked+"\n") ||
			!strings.Contains(stdout, "courier-mise-offline=true\n") {
			t.Errorf("bootstrap stdout missing the hermetic diagnostics:\n%s", stdout)
		}
	})

	t.Run("no baked toolchain keeps networked mise", func(t *testing.T) {
		// A toolchain path that does not exist: the wiring must export
		// nothing, so mise sees neither MISE_OFFLINE nor MISE_DATA_DIR.
		binDir := offlineEchoStandIn(t, t.TempDir())
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScriptEnv(t, script, repo, binDir, t.TempDir(),
			"COURIER_MISE_TOOLCHAIN_DIR="+filepath.Join(t.TempDir(), "absent"))
		if runErr != nil {
			t.Fatalf("bootstrap script failed: %v", runErr)
		}
		if !strings.Contains(stdout, "offline=unset\n") || !strings.Contains(stdout, "data=unset\n") {
			t.Errorf("without a baked toolchain the wiring must export nothing:\n%s", stdout)
		}
		if !strings.Contains(stdout, "courier-mise-offline=false\n") {
			t.Errorf("bootstrap stdout missing the offline=false diagnostic:\n%s", stdout)
		}
	})

	t.Run("env capture sees the same hermetic wiring", func(t *testing.T) {
		baked := bakedToolchainDir(t)
		_ = os.RemoveAll("/courier-toolchain-cache/mise-data")
		binDir := offlineEchoStandIn(t, t.TempDir())
		script, err := EnvCaptureScript(baseOID)
		if err != nil {
			t.Fatalf("EnvCaptureScript: %v", err)
		}
		stdout, runErr := runScriptEnv(t, script, repo, binDir, t.TempDir(),
			"COURIER_MISE_TOOLCHAIN_DIR="+baked)
		if runErr != nil {
			t.Fatalf("capture script failed: %v", runErr)
		}
		if !strings.Contains(stdout, "MISE_OFFLINE_SEEN=true\x00") ||
			!strings.Contains(stdout, "MISE_DATA_DIR_SEEN=") {
			t.Errorf("capture stdout missing the wired environment:\n%q", stdout)
		}
	})

	t.Run("oversized capture fails closed", func(t *testing.T) {
		big := "BIG=" + strings.Repeat("x", 70000) + "\\000"
		binDir := miseStandIn(t, t.TempDir(), big)
		script, err := EnvCaptureScript(baseOID)
		if err != nil {
			t.Fatalf("EnvCaptureScript: %v", err)
		}
		_, runErr := runScript(t, script, repo, binDir, t.TempDir())
		if runErr == nil {
			t.Fatal("an oversized capture must fail the task, not be truncated or passed through")
		}
	})

	t.Run("absent base object fails closed", func(t *testing.T) {
		binDir := miseStandIn(t, t.TempDir(), "")
		const absentOID = "0123456789abcdef0123456789abcdef01234567"
		script, err := BootstrapScript(absentOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScript(t, script, repo, binDir, t.TempDir())
		if runErr == nil {
			t.Fatal("a base whose objects are absent must fail the materialization guard")
		}
		// Even this failure path carries the trusted diagnostics: the EXIT
		// trap is terminal in every outcome.
		for _, key := range []string{"courier-mise-path=", "courier-mise-version=", "courier-mise-data-dir="} {
			if !strings.Contains(stdout, key) {
				t.Errorf("failure-path stdout missing diagnostic %q:\n%s", key, stdout)
			}
		}
	})

	t.Run("archive failure after partial output fails closed", func(t *testing.T) {
		binDir := miseStandIn(t, t.TempDir(), "")
		// A git stand-in for a corrupted object store: it writes a valid
		// tar carrying the contract file to the -o path (the partial
		// archive a mid-stream object failure emits) and then exits
		// nonzero. A pipeline would hand tar the partial archive and
		// discard this exit status; the guarded two-step must fail the
		// task before extraction, so mise never runs against the partial
		// tree even though the contract file is present in it.
		gitStub := "#!/bin/sh\n" +
			"out=\"\"\n" +
			"prev=\"\"\n" +
			"for a in \"$@\"; do\n" +
			"  if [ \"$prev\" = \"-o\" ]; then out=\"$a\"; fi\n" +
			"  prev=\"$a\"\n" +
			"done\n" +
			"stage=\"$(mktemp -d)\"\n" +
			"mkdir -p \"$stage/.mise\"\n" +
			"printf '[tasks.bootstrap]\\n' > \"$stage/.mise/config.toml\"\n" +
			// Emit the archive on whichever channel the caller asked
			// for: the -o file when given, stdout otherwise. The
			// stdout branch reproduces the pre-fix pipeline's stream,
			// so swapping in the pre-fix script demonstrates this
			// exact failure against the same stand-in.
			"if [ -n \"$out\" ]; then\n" +
			"  tar -cf \"$out\" -C \"$stage\" .mise\n" +
			"else\n" +
			"  tar -cf - -C \"$stage\" .mise\n" +
			"fi\n" +
			"rm -rf \"$stage\"\n" +
			"exit 1\n"
		if err := os.WriteFile(filepath.Join(binDir, "git"), []byte(gitStub), 0o755); err != nil {
			t.Fatal(err)
		}
		scratch := filepath.Join(t.TempDir(), "tmp")
		if err := os.MkdirAll(scratch, 0o755); err != nil {
			t.Fatal(err)
		}
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScript(t, script, repo, binDir, scratch)
		if runErr == nil {
			t.Fatal("a git archive that fails after emitting a partial archive must fail the task")
		}
		if strings.Contains(stdout, "bootstrap-ran") {
			t.Errorf("mise ran against the partial materialization:\n%s", stdout)
		}
		entries, err := os.ReadDir(scratch)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("materialization or archive survived the EXIT trap: %v", entries)
		}
	})
}

// binInstallingMise writes a mise stand-in whose bootstrap task follows the
// repo-root bin/ convention (#446 review): it installs bin/controller-gen,
// bin/setup-envtest, and bin/.tool-pins under the materialization root.
// When failAfter is set, it installs and then exits nonzero, the way a
// bootstrap that dies mid-install does.
func binInstallingMise(t *testing.T, dir string, failAfter bool) string {
	t.Helper()
	bin := filepath.Join(dir, "mise-bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	run := "  run) mkdir -p bin\n" +
		"    printf '#!/bin/sh\\nprintf \"controller-gen fake\\n\"\\n' > bin/controller-gen\n" +
		"    chmod 755 bin/controller-gen\n" +
		"    printf '#!/bin/sh\\nprintf \"setup-envtest fake\\n\"\\n' > bin/setup-envtest\n" +
		"    chmod 755 bin/setup-envtest\n" +
		"    printf 'fake-tool-pins\\n' > bin/.tool-pins\n" +
		"    printf 'bootstrap-ran\\n' ;;\n"
	if failAfter {
		run = "  run) mkdir -p bin; printf 'x' > bin/controller-gen; printf 'bootstrap-failing\\n'; exit 3 ;;\n"
	}
	script := "#!/bin/sh\n" +
		"case \"$1\" in\n" +
		"  --version) printf 'mise 2024.10.29 (stand-in)\\n' ;;\n" +
		run +
		"  *) printf 'unexpected mise invocation: %s\\n' \"$*\" >&2; exit 64 ;;\n" +
		"esac\n"
	path := filepath.Join(bin, "mise")
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

// TestBootstrapTransferMakesToolsUsableInWorkspace is the #446 review
// integration regression: a contract whose bootstrap installs repository-
// local tools under the materialization's bin/ must leave those outputs
// present and usable to subsequent workspace commands, not deleted with
// the temporary materialization. It pins the four workspace outcomes of
// the transfer: success moves the tools (executable, runnable from the
// workspace, merged into a pre-existing bin/ without nesting), a failed
// bootstrap transfers nothing, and a bootstrap that installs nothing
// leaves the workspace untouched.
func TestBootstrapTransferMakesToolsUsableInWorkspace(t *testing.T) {
	if err := scriptToolsRequired(); err != nil {
		t.Skipf("script execution tools unavailable: %v", err)
	}
	t.Run("installed tools survive into the workspace and run there", func(t *testing.T) {
		repo, baseOID := baseRepoWithContract(t)
		if err := os.MkdirAll(filepath.Join(repo, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "bin", "pre-existing.txt"), []byte("keep\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		binDir := binInstallingMise(t, t.TempDir(), false)
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		if _, runErr := runScript(t, script, repo, binDir, t.TempDir()); runErr != nil {
			t.Fatalf("bootstrap script failed: %v", runErr)
		}
		for _, name := range []string{"controller-gen", "setup-envtest", ".tool-pins"} {
			info, err := os.Stat(filepath.Join(repo, "bin", name))
			if err != nil {
				t.Fatalf("workspace bin/%s missing after bootstrap: %v", name, err)
			}
			if name != ".tool-pins" && info.Mode()&0o111 == 0 {
				t.Errorf("workspace bin/%s lost its executable bit: %v", name, info.Mode())
			}
		}
		if _, err := os.Stat(filepath.Join(repo, "bin", "pre-existing.txt")); err != nil {
			t.Errorf("transfer removed a pre-existing bin/ entry: %v", err)
		}
		if _, err := os.Stat(filepath.Join(repo, "bin", "bin")); !os.IsNotExist(err) {
			t.Errorf("transfer nested bin inside the workspace bin/")
		}
		// Usable by a subsequent workspace command — exactly what a later
		// make controller-gen does from the workspace root.
		cmd := exec.Command("sh", "-c", "./bin/controller-gen")
		cmd.Dir = repo
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("subsequent workspace command could not run bin/controller-gen: %v", err)
		}
		if got := string(out); got != "controller-gen fake\n" {
			t.Errorf("workspace command output = %q, want the transferred tool's output", got)
		}
	})

	t.Run("failed bootstrap transfers nothing", func(t *testing.T) {
		repo, baseOID := baseRepoWithContract(t)
		binDir := binInstallingMise(t, t.TempDir(), true)
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		stdout, runErr := runScript(t, script, repo, binDir, t.TempDir())
		if runErr == nil {
			t.Fatal("a failing bootstrap task must fail the task")
		}
		if _, err := os.Stat(filepath.Join(repo, "bin")); !os.IsNotExist(err) {
			t.Errorf("a failed bootstrap must transfer nothing into the workspace; bin/ exists: %v", err)
		}
		for _, key := range []string{"courier-mise-path=", "courier-mise-version=", "courier-mise-data-dir="} {
			if !strings.Contains(stdout, key) {
				t.Errorf("failure-path stdout missing diagnostic %q:\n%s", key, stdout)
			}
		}
	})

	t.Run("bootstrap installing nothing leaves the workspace untouched", func(t *testing.T) {
		repo, baseOID := baseRepoWithContract(t)
		binDir := miseStandIn(t, t.TempDir(), "")
		script, err := BootstrapScript(baseOID)
		if err != nil {
			t.Fatalf("BootstrapScript: %v", err)
		}
		if _, runErr := runScript(t, script, repo, binDir, t.TempDir()); runErr != nil {
			t.Fatalf("bootstrap script failed: %v", runErr)
		}
		if _, err := os.Stat(filepath.Join(repo, "bin")); !os.IsNotExist(err) {
			t.Errorf("a contract with no bin/ output must not gain one in the workspace: %v", err)
		}
	})
}
