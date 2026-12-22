#!/bin/bash
# Exercise the bounded retry around `go mod vendor` in
# hack/package-corresponding-source.sh.
#
# The fixture is a real git repository with a real go.mod, so the packager runs
# its own code path: archive the committed tree, vendor, build, and package.
# The fixture resolves its one dependency from a directory replacement, so the
# success path needs no network. The fault injection removes that replacement
# and points the go command at an offline proxy with an empty module cache,
# which reproduces a module fetch failure; later attempts run for real.

set -euo pipefail

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
packager="$script_dir/package-corresponding-source.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/empty-cache"

pass=0
fail=0

report() {
  local status="$1" desc="$2" detail="${3:-}"
  if [ -n "$detail" ]; then
    echo "$status: $desc ($detail)"
  else
    echo "$status: $desc"
  fi
  if [ "$status" = "PASS" ]; then
    pass=$((pass + 1))
  else
    fail=$((fail + 1))
  fi
}

check() {
  local desc="$1" expected="$2" actual="$3"
  if [ "$actual" = "$expected" ]; then
    report PASS "$desc"
  else
    report FAIL "$desc" "got=[$actual] want=[$expected]"
  fi
}

real_go="$(command -v go || true)"
if [ -z "$real_go" ]; then
  echo "go is required to run this harness" >&2
  exit 1
fi

# The fixture tree the packager archives.
fixture="$work/fixture"
mkdir -p "$fixture/cmd/app" "$fixture/third_party/cmp/cmp"
cat > "$fixture/go.mod" <<'EOF'
module example.com/app

go 1.21

require github.com/google/go-cmp v0.7.0

replace github.com/google/go-cmp => ./third_party/cmp
EOF
cat > "$fixture/go.sum" <<'EOF'
github.com/google/go-cmp v0.7.0 h1:wk8382ETsv4JYUZwIsn6YpYiWiBsYLSJiTsyBybVuN8=
github.com/google/go-cmp v0.7.0/go.mod h1:pXiqmnSA92OHEEa9HXL2W4E7lf9JzCmGVUdgjX3N/iU=
EOF
cat > "$fixture/third_party/cmp/go.mod" <<'EOF'
module github.com/google/go-cmp

go 1.21
EOF
cat > "$fixture/third_party/cmp/cmp/cmp.go" <<'EOF'
package cmp

func Diff(want, got any) string { return "" }
EOF
cat > "$fixture/cmd/app/main.go" <<'EOF'
package main

import "github.com/google/go-cmp/cmp"

func main() { println(cmp.Diff(1, 1)) }
EOF
git -C "$fixture" init -q 2>/dev/null
git -C "$fixture" add -A
git -C "$fixture" -c user.email=ci@localhost -c user.name=ci commit -qm "fixture tree"
fixture_epoch="$(git -C "$fixture" show -s --format=%ct HEAD)"

# The go command stand-in: the first N `go mod vendor` calls fail the way a
# transient module-proxy error does, and every later call runs for real.
shim="$work/shim"
mkdir -p "$shim"
cat > "$shim/go" <<'EOF'
#!/usr/bin/env bash
set -uo pipefail
real_go="$COURIER_TEST_REAL_GO"
if [ "${1:-}" = "mod" ] && [ "${2:-}" = "vendor" ]; then
  count_file="$COURIER_TEST_COUNT_FILE"
  count=0
  if [ -f "$count_file" ]; then
    count="$(cat "$count_file")"
  fi
  count=$((count + 1))
  printf '%s' "$count" > "$count_file"
  if [ "$count" -le "$COURIER_TEST_FAIL_ATTEMPTS" ]; then
    cp go.mod go.mod.fault-injection
    sed -i '/^replace /d' go.mod
    GOPROXY=off GOMODCACHE="$COURIER_TEST_EMPTY_CACHE" "$real_go" "$@"
    rc=$?
    mv go.mod.fault-injection go.mod
    exit "$rc"
  fi
fi
exec "$real_go" "$@"
EOF
cat > "$shim/sleep" <<'EOF'
#!/usr/bin/env bash
# The retry backoff must not slow the harness down.
exit 0
EOF
chmod +x "$shim/go" "$shim/sleep"

count_file="$work/vendor-count"

run_packager() {
  local out="$1" log="$2" fail_attempts="$3" rc=0
  : > "$count_file"
  (
    cd "$fixture"
    PATH="$shim:$PATH" \
      COURIER_TEST_REAL_GO="$real_go" \
      COURIER_TEST_COUNT_FILE="$count_file" \
      COURIER_TEST_FAIL_ATTEMPTS="$fail_attempts" \
      COURIER_TEST_EMPTY_CACHE="$work/empty-cache" \
      GOFLAGS= GOSUMDB=off GOTOOLCHAIN=local \
      bash "$packager" "$out"
  ) >"$log" 2>&1 || rc=$?
  printf '%s' "$rc"
}

vendor_call_count() {
  cat "$count_file"
}

check_archive_layout() {
  local desc="$1" out="$2" entries missing=""
  if [ ! -f "$out" ]; then
    report FAIL "$desc" "no archive produced"
    return
  fi
  entries="$(tar -tzf "$out" 2>/dev/null)" || {
    report FAIL "$desc" "unreadable archive"
    return
  }
  for want in courier/go.mod courier/go.sum courier/cmd/app/main.go \
    courier/vendor/modules.txt courier/vendor/github.com/google/go-cmp/cmp/cmp.go; do
    if ! printf '%s\n' "$entries" | grep -Fxq "$want"; then
      missing="$missing $want"
    fi
  done
  if [ -n "$missing" ]; then
    report FAIL "$desc" "missing:$missing"
    return
  fi
  if printf '%s\n' "$entries" | LC_ALL=C sort -c 2>/dev/null; then
    report PASS "$desc"
  else
    report FAIL "$desc" "entries are not sorted"
  fi
}

check_archive_metadata() {
  local desc="$1" out="$2" header extracted owner
  header="$(od -An -tx1 -N8 "$out" | tr -d ' \n')"
  if [ "$header" = "1f8b080000000000" ]; then
    report PASS "$desc: gzip header carries no timestamp"
  else
    report FAIL "$desc: gzip header carries no timestamp" "header=[$header]"
  fi
  extracted="$work/extracted"
  rm -rf "$extracted"
  mkdir -p "$extracted"
  tar -xzf "$out" -C "$extracted"
  if [ "$(stat -c %Y "$extracted/courier/go.mod")" = "$fixture_epoch" ]; then
    report PASS "$desc: entries carry the commit timestamp"
  else
    report FAIL "$desc: entries carry the commit timestamp" \
      "mtime=$(stat -c %Y "$extracted/courier/go.mod") epoch=$fixture_epoch"
  fi
  owner="$(tar --numeric-owner -tvzf "$out" | awk '$2 != "0/0" { print $2; exit }')"
  if [ -z "$owner" ]; then
    report PASS "$desc: entries are owned by 0/0"
  else
    report FAIL "$desc: entries are owned by 0/0" "owner=[$owner]"
  fi
}

# The success path is unchanged: one vendoring attempt, one archive.
out="$work/success.tar.gz"
log="$work/success.log"
rc="$(run_packager "$out" "$log" 0)"
check "success path exits 0" 0 "$rc"
check "success path vendors once" 1 "$(vendor_call_count)"
if grep -q "retrying" "$log"; then
  report FAIL "success path does not retry" "$(cat "$log")"
else
  report PASS "success path does not retry"
fi
check_archive_layout "success path archive layout" "$out"
check_archive_metadata "success path archive metadata" "$out"

# A transient failure is retried and the run recovers.
out="$work/recovery.tar.gz"
log="$work/recovery.log"
rc="$(run_packager "$out" "$log" 1)"
check "recovered run exits 0" 0 "$rc"
check "recovered run vendors twice" 2 "$(vendor_call_count)"
if grep -q "retrying" "$log"; then
  report PASS "recovered run reports the retry"
else
  report FAIL "recovered run reports the retry" "$(cat "$log")"
fi
if grep -q "module lookup disabled by GOPROXY=off" "$log"; then
  report PASS "recovered run keeps the go error visible"
else
  report FAIL "recovered run keeps the go error visible" "$(cat "$log")"
fi
check_archive_layout "recovered run archive layout" "$out"

# Every attempt failing still ends the run non-zero with the go error visible.
out="$work/exhausted.tar.gz"
log="$work/exhausted.log"
rc="$(run_packager "$out" "$log" 3)"
check "exhausted run exits non-zero" 1 "$rc"
check "exhausted run stops at the attempt bound" 3 "$(vendor_call_count)"
if grep -q "module lookup disabled by GOPROXY=off" "$log"; then
  report PASS "exhausted run keeps the go error visible"
else
  report FAIL "exhausted run keeps the go error visible" "$(cat "$log")"
fi
if grep -q "failed after 3 attempts" "$log"; then
  report PASS "exhausted run reports the exhausted bound"
else
  report FAIL "exhausted run reports the exhausted bound" "$(cat "$log")"
fi
if [ -f "$out" ]; then
  report FAIL "exhausted run produces no archive" "$out exists"
else
  report PASS "exhausted run produces no archive"
fi

echo
echo "total: $((pass + fail)) passed: $pass failed: $fail"
if [ "$fail" -gt 0 ]; then
  exit 1
fi
