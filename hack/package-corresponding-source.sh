#!/usr/bin/env bash
set -euo pipefail

# Package the exact committed tree and its build-relevant vendored Go dependencies.
out=$(realpath -m "${1:?output archive required}")
revision=$(git rev-parse HEAD)
epoch=$(git show -s --format=%ct "$revision")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/courier" "$(dirname "$out")"
git archive "$revision" | tar -xf - -C "$work/courier"

# A transient module-proxy error must not redden the gate: retry the vendoring
# a bounded number of times, then fail with the last go error visible.
vendor_attempts=3
vendor_retry_delay=5
attempt=1
while true; do
  if (cd "$work/courier" && go mod vendor); then
    break
  fi
  if [ "$attempt" -ge "$vendor_attempts" ]; then
    echo "go mod vendor failed after $vendor_attempts attempts" >&2
    exit 1
  fi
  echo "go mod vendor failed on attempt $attempt of $vendor_attempts; retrying in ${vendor_retry_delay}s" >&2
  attempt=$((attempt + 1))
  sleep "$vendor_retry_delay"
done

(
  cd "$work/courier"
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOPROXY=off GOSUMDB=off go build -mod=vendor ./cmd/...
)
tar --sort=name --mtime="@$epoch" --owner=0 --group=0 --numeric-owner -C "$work" -cf - courier | gzip -n > "$out"
