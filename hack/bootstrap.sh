#!/bin/sh
# Reproducible development bootstrap entrypoint (#416).
#
# usage:
#   hack/bootstrap.sh          ensure mise, then run the "bootstrap" mise task
#   hack/bootstrap.sh tools    internal: run the toolchain steps inside a
#                              mise environment (invoked by [tasks.bootstrap])
#
# Noninteractive, non-root, idempotent: no sudo, no global config mutation,
# no git-hook installation, no test suite, no source generation or formatting.
# The mise launcher is pinned by version and SHA-256 below; everything else
# is pinned by .mise/config.toml, .mise/mise.lock, and the Makefile.
# GNU make targets remain available where make is installed; make is not required.
# Prerequisites: git, and one of curl, wget, or node when mise is absent.

set -eu

# shellcheck disable=SC1007  # CDPATH= prefix is the deliberate CDPATH guard
REPO_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$REPO_ROOT"

# Pinned mise launcher. To bump: raise MISE_VERSION here and in .mise/config.toml
# (min_version), and replace the digests with those from the release's
# SHASUMS256.txt (https://github.com/jdx/mise/releases).
MISE_VERSION=v2026.10.17

log() { printf 'bootstrap: %s\n' "$*"; }
fail() { printf 'bootstrap: %s\n' "$*" >&2; exit 1; }

# Failing inside a command substitution would only exit the subshell, so the
# checksum-tool requirement is guarded up front, before any verification or
# destructive cleanup runs.
command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 ||
	fail "verifying mise requires sha256sum or shasum"

sha256_of() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	else
		shasum -a 256 "$1" | awk '{print $1}'
	fi
}

# The pinned launcher's digest for this platform, resolved on demand: the
# version string alone is not proof of provenance, so every mise executable
# this script runs is digest-checked first.
mise_asset=
mise_sha256=
resolve_mise_digest() {
	[ -n "$mise_sha256" ] && return 0
	case "$(uname -s)/$(uname -m)" in
		Linux/x86_64)
			mise_asset="mise-${MISE_VERSION}-linux-x64"
			mise_sha256=fe6dd17e68e09682b31d2e7bb7bb755d22636ac1af5d94621e300f2ca9e9fe8a
			;;
		Linux/aarch64)
			mise_asset="mise-${MISE_VERSION}-linux-arm64"
			mise_sha256=e90904144ba4377c5fbe385f429830282c68f3b4f9c690bf6c5a2ae9b74a809b
			;;
		Darwin/arm64)
			mise_asset="mise-${MISE_VERSION}-macos-arm64"
			mise_sha256=9e27709db5eb1e900d83149418d3067309f2a5004d4994d94246ab658ba4a3ce
			;;
		Darwin/x86_64)
			mise_asset="mise-${MISE_VERSION}-macos-x64"
			mise_sha256=dac5d6db5e315d8e4f096c6ead9279d342e09fdcb5c373d0df5c7dcce8195746
			;;
		*)
			fail "unsupported platform $(uname -s)/$(uname -m): no pinned digest to verify mise against; install mise ${MISE_VERSION} yourself and run 'mise run bootstrap' directly"
			;;
	esac
}

# A mise executable is trusted only when its digest matches the pinned
# launcher's release asset; anything else must not run the bootstrap steps.
mise_is_pinned() {
	resolve_mise_digest
	[ "$(sha256_of "$1")" = "$mise_sha256" ]
}

run_tools_steps() {
	command -v git >/dev/null 2>&1 ||
		fail "git is required but not on PATH"

	# internal/harness bundle validation requires git >= 2.41 (README
	# Prerequisites); fail clearly so a host that cannot run the
	# authoritative suite does not get reported as ready. The override is
	# for environments where git is known-old and the gap is accepted.
	git_version=$(git version | awk '{print $3}')
	if ! printf '%s\n%s\n' '2.41' "$git_version" | sort -V -C; then
		[ "${BOOTSTRAP_ALLOW_OLD_GIT:-}" = "1" ] ||
			fail "git ${git_version} < 2.41 (README Prerequisites); internal/harness bundle tests fail on this version gap alone. Upgrade git, or set BOOTSTRAP_ALLOW_OLD_GIT=1 to proceed knowingly."
		log "warning: BOOTSTRAP_ALLOW_OLD_GIT=1 set; continuing with git ${git_version} < 2.41 (bundle tests fail on this version gap)"
	fi

	log "installing pinned tools from .mise/config.toml + .mise/mise.lock"
	# The task process may lack the launcher's mise on PATH (e.g. a
	# user-local install outside PATH), so the launcher passes it through.
	# mise's own error goes to stderr first and is the record of the
	# failure: this line only adds the recovery hint for the one cause it
	# cannot know, so a permission or environment error is never labeled
	# as a stale lockfile (#1185).
	"${BOOTSTRAP_MISE:-mise}" install --locked ||
		fail "mise install --locked failed; see the mise error above — only if you changed tool versions, run 'mise lock' and commit .mise/mise.lock"

	# Repo-local build dependencies are installed from the Makefile pins.
	sh "$REPO_ROOT/hack/tools.sh" install
	se_pin=$(sed -n 's/^ENVTEST_VERSION ?= //p' Makefile)

	# envtest assets only — the suite itself stays behind an explicit task.
	k8s=$(sed -n 's/^ENVTEST_K8S_VERSION ?= //p' Makefile)
	[ -n "$k8s" ] || fail "could not read ENVTEST_K8S_VERSION from Makefile"
	# Under the offline toolchain contract (a secure worker with the baked
	# toolchain image, see #797) the assets resolve only from the image's
	# pre-materialized store: networked index fetches are refused by the
	# worker's network contract, so installed-only resolution names the
	# missing pin honestly instead of dying on a download.
	if [ "${MISE_OFFLINE:-}" = "true" ] && [ -n "${COURIER_ENVTEST_STORE:-}" ] && [ -d "$COURIER_ENVTEST_STORE" ]; then
		assets=$(XDG_DATA_HOME="$COURIER_ENVTEST_STORE" ENVTEST_INSTALLED_ONLY=true bin/setup-envtest use -p path "$k8s")
	else
		assets=$(bin/setup-envtest use -p path "$k8s")
	fi

	log "environment ready"
	printf 'git: %s (%s)\n' "$git_version" "$(command -v git)"
	printf 'go: %s (%s)\n' "$(go version | awk '{print $3}')" "$(command -v go)"
	printf 'helm: %s (%s)\n' "$(helm version --short)" "$(command -v helm)"
	if command -v make >/dev/null 2>&1; then
		printf 'make: %s (%s)\n' "$(make --version | awk 'NR==1{print $3}')" "$(command -v make)"
	else
		printf "make: not found (optional; 'mise run check' and 'mise run test' do not require it)\n"
	fi
	if ! command -v cc >/dev/null 2>&1 && ! command -v gcc >/dev/null 2>&1 && ! command -v clang >/dev/null 2>&1; then
		log "warning: no C compiler (cc/gcc/clang) on PATH; 'mise run test' will refuse to run the race suite ('go test -race' requires cgo)"
	fi
	printf 'controller-gen: %s (%s)\n' "$(bin/controller-gen --version)" "$REPO_ROOT/bin/controller-gen"
	printf 'setup-envtest: pinned %s (%s)\n' "$se_pin" "$REPO_ROOT/bin/setup-envtest"
	printf 'envtest assets: k8s %s (%s)\n' "$k8s" "$assets"
	printf 'GOMODCACHE=%s\n' "$(go env GOMODCACHE)"
	printf 'GOCACHE=%s\n' "$(go env GOCACHE)"
	# Follow-up commands must work even when the launcher's directory is not
	# on PATH: print the resolved launcher and a copy/pasteable invocation
	# for that case.
	launcher=${BOOTSTRAP_MISE:-mise}
	case $launcher in
	*/*) ;;
	*) launcher=$(command -v "$launcher" 2>/dev/null || printf '%s' "$launcher") ;;
	esac
	printf 'mise: %s\n' "$launcher"
	case ":$PATH:" in
	*":$(dirname "$launcher"):"*)
		printf 'To reuse this environment in later commands: mise exec -- <command>\n'
		;;
	*)
		printf '%s is not on PATH; invoke the launcher by absolute path, e.g.\n' "$(dirname "$launcher")"
		printf '  "%s" run check\n' "$launcher"
		printf '  "%s" exec -- <command>\n' "$launcher"
		;;
	esac
}

if [ "${1:-}" = "tools" ]; then
	run_tools_steps
	exit 0
fi

# A mise already on PATH is used only when its digest matches the pinned
# launcher; the binary is not executed at all before that check, so a stale,
# spoofed, or arbitrary installation can neither run the bootstrap steps nor
# break the one-command setup.
path_mise=$(command -v mise || true)
if [ -n "$path_mise" ]; then
	if mise_is_pinned "$path_mise"; then
		BOOTSTRAP_MISE=$path_mise
		export BOOTSTRAP_MISE
		exec "$path_mise" run bootstrap
	fi
	log "mise on PATH at ${path_mise} does not match the pinned launcher; installing the pinned launcher instead"
fi

if [ -z "${MISE_INSTALL_DIR:-}" ] && [ -z "${HOME:-}" ]; then
	fail "HOME is unset; set MISE_INSTALL_DIR to a writable directory for the user-scoped mise install"
fi
MISE_BIN=${MISE_INSTALL_DIR:-$HOME/.local/bin}/mise
replace_mise=
if [ -x "$MISE_BIN" ] && ! mise_is_pinned "$MISE_BIN"; then
	log "mise at ${MISE_BIN} does not match the pinned launcher digest; reinstalling"
	replace_mise=1
fi
# A mismatched launcher is never removed up front: the staged download below
# replaces it atomically only after the pinned asset verifies, so a host with
# no downloader keeps its existing mise instead of losing it on a failed run.
if [ ! -x "$MISE_BIN" ] || [ "$replace_mise" = 1 ]; then
	resolve_mise_digest

	tmp=$(mktemp -d)
	trap 'rm -rf "$tmp" "$MISE_BIN".tmp.$$' EXIT
	url="https://github.com/jdx/mise/releases/download/${MISE_VERSION}/${mise_asset}"
	log "installing pinned mise ${MISE_VERSION} (${mise_asset})"
	if command -v curl >/dev/null 2>&1; then
		curl -fsSL -o "$tmp/mise" "$url"
	elif command -v wget >/dev/null 2>&1; then
		wget -nv -O "$tmp/mise" "$url"
	elif command -v node >/dev/null 2>&1; then
		# shellcheck disable=SC2016  # JS template: $1/$2 are process.argv, not shell refs
		node -e '
const [url, dest] = process.argv.slice(1);
fetch(url).then((r) => {
	if (!r.ok) throw new Error(`HTTP ${r.status}`);
	return r.arrayBuffer();
}).then((b) => require("fs").writeFileSync(dest, Buffer.from(b))
).catch((e) => { console.error(`download failed: ${e.message}`); process.exit(1); });
' "$url" "$tmp/mise"
	else
		fail "downloading mise requires curl, wget, or node"
	fi

	got=$(sha256_of "$tmp/mise")
	[ "$got" = "$mise_sha256" ] ||
		fail "checksum mismatch for ${mise_asset}: got ${got}, want ${mise_sha256}"

	mkdir -p "$(dirname "$MISE_BIN")"
	cp "$tmp/mise" "$MISE_BIN.tmp.$$"
	chmod 755 "$MISE_BIN.tmp.$$"
	mv "$MISE_BIN.tmp.$$" "$MISE_BIN"
	rm -rf "$tmp"
	log "installed mise at ${MISE_BIN}"
	case ":$PATH:" in
	*":$(dirname "$MISE_BIN"):"*) ;;
	*) log "note: $(dirname "$MISE_BIN") is not on PATH; prefix later commands with it or use mise exec --" ;;
	esac
fi

BOOTSTRAP_MISE=$MISE_BIN
export BOOTSTRAP_MISE
exec "$MISE_BIN" run bootstrap
