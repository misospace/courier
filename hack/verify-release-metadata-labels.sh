#!/usr/bin/env bash
# docker/metadata-action derives org.opencontainers.image.licenses from the
# repository license (AGPL-3.0) and, when passed as build labels, overrides
# the Dockerfile's AGPL-3.0-only label on published images; the v0.1.28
# release failed its post-push license gate because of that. Every
# metadata-action step in the release workflow must pin the Dockerfile value
# explicitly. CI image builds do not apply those overrides, so this check is
# the only place the discrepancy surfaces before a release is cut.
set -euo pipefail

workflow=.github/workflows/release.yaml
dockerfile=Dockerfile

expected=$(sed -n 's/^[[:space:]]*LABEL org\.opencontainers\.image\.licenses="\([^"]*\)".*/\1/p' "$dockerfile" | head -n 1)
if [[ -z "$expected" ]]; then
  echo "$dockerfile: no org.opencontainers.image.licenses LABEL found" >&2
  exit 1
fi

awk -v workflow="$workflow" -v expected="$expected" '
  function report() {
    printf "%s: docker/metadata-action step at line %d lacks a labels pin of org.opencontainers.image.licenses=%s\n", workflow, start, expected > "/dev/stderr"
    bad = 1
  }
  /^      - / { if (meta && !ok) report(); meta = 0; ok = 0; in_labels = 0 }
  /uses: docker\/metadata-action/ { meta = 1; seen = 1; start = NR; ok = 0; in_labels = 0 }
  meta && /^          labels:/ { in_labels = 1; next }
  meta && in_labels && /^            / { if (index($0, "org.opencontainers.image.licenses=" expected)) ok = 1; next }
  meta && in_labels { in_labels = 0 }
  END {
    if (meta && !ok) report()
    if (!seen) { print workflow ": no docker/metadata-action steps found" > "/dev/stderr"; bad = 1 }
    exit bad
  }
' "$workflow"