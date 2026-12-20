#!/bin/sh
set -eu

# shellcheck disable=SC1007  # CDPATH= prefix is the deliberate CDPATH guard
REPO_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$REPO_ROOT"

# Canonical observability assets live under observability/ and are packaged
# into the chart verbatim. The chart reads them with .Files.Get, so Helm never
# interpolates Grafana ${...} or {{ $labels.* }} tokens; the copy must stay a
# byte-for-byte match, which the chart tests and CI drift check enforce.
copy_pair() {
	src=$1
	dst=$2
	[ -f "$src" ] || {
		printf 'sync-observability-assets: missing source %s\n' "$src" >&2
		exit 1
	}
	mkdir -p "$(dirname -- "$dst")"
	cp "$src" "$dst"
}

copy_pair observability/dashboards/courier-overview.json charts/courier/observability/dashboards/courier-overview.json
copy_pair observability/rules/courier-alerts.yml charts/courier/observability/rules/courier-alerts.yml
