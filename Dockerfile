# Base images are pinned tag@sha256 for reproducible builds. Renovate updates
# these automatically; to bump by hand, resolve the tag's current digest
# (`crane digest <image:tag>`, or the gcr.io web UI for distroless) and
# replace the digest. Never retag to a different version.

# BINARIES selects where the manager and executor binaries come from: builder
# compiles them here (release builds), prebuilt copies them from dist/ (CI builds
# them on the runner, where the Go build cache persists between runs).
ARG BINARIES=builder

# Global: the toolchain bake and the coordinator-go gate both read it, so a --build-arg override reaches both.
ARG CONTROLLER_TOOLS_VERSION=v0.16.5

# Build the manager and executor binaries.
FROM golang:1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a AS source-tree
ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace
COPY go.mod go.mod
COPY go.sum go.sum
RUN --mount=type=cache,target=/go/pkg/mod \
	go mod download

COPY cmd/ cmd/
COPY api/ api/
COPY internal/ internal/

FROM source-tree AS go-notices
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod vendor && \
    mkdir -p /notices/modules /notices/go && \
    cd vendor && \
    find . -type f \( -iname 'license*' -o -iname 'copying*' -o -iname 'copyright*' -o -iname 'notice*' -o -iname 'patents*' -o -iname 'authors*' -o -iname 'contributors*' -o -iname 'legal*' \) \
      -exec cp --parents {} /notices/modules/ \; && \
    cp /usr/local/go/LICENSE /usr/local/go/PATENTS /notices/go/ && \
    test -n "$(find /notices/modules -type f -print -quit)"

FROM source-tree AS builder
RUN --mount=type=cache,target=/go/pkg/mod \
	--mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} \
	go build -o manager cmd/main.go && \
	go build -o courier-executor ./cmd/courier-executor && \
	go build -o courier-control ./cmd/courier-control && \
	go build -o courier-worker ./cmd/courier-worker && \
	go build -o courier-broker ./cmd/courier-broker && \
	go build -o courier-dependency-cache ./cmd/courier-dependency-cache && \
	go build -o courier-console ./cmd/courier-console

FROM builder AS binaries-builder

FROM scratch AS binaries-prebuilt
# Each image job populates dist/ with only the binaries it needs; the
# directory copy is tolerant of that.
COPY dist/ /workspace/

FROM binaries-${BINARIES} AS binaries

FROM golang:1.27.5@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a AS toolchain
ARG CONTROLLER_TOOLS_VERSION
ARG HELM_VERSION=v4.3.3

# Bake each tool binary and record its Go module dependency set (modules.txt:
# the modules whose packages are linked into that binary) plus the license and
# notice files of those modules under modules/, so the go image redistributes
# the notices of the dependency graph inside the baked controller-gen and Helm,
# not only the tools' own LICENSE. The module set is read from the build info
# of the baked binary itself, so the manifest names the modules that are
# actually linked in. A throwaway module reproduces the tool's build list to
# locate the module source directories, and its resolution must agree with the
# build info, so a version drift fails the bake. install -D normalizes modes
# because the read-only module cache directory, unlike go-notices' writable
# vendor tree, would otherwise make cp --parents drop nested notice files.
# notices.txt records the exact files each module contributes, so the recorded
# set and the copied tree cannot diverge. Every module listed in modules.txt
# must contribute at least one notice file, and no two modules may write the
# same notice path, so the bake fails closed if any single module's notices
# are absent, not only if the whole tree is empty.
RUN --mount=type=cache,target=/go/pkg/mod \
	--mount=type=cache,target=/root/.cache/go-build \
	set -eu; \
	bake_tool() { \
		name="$1"; pkg="$2"; mod="$3"; ver="$4"; \
		GOBIN=/out go install "${pkg}@${ver}"; \
		notice="/out/notices/${name}"; \
		own="$(find "$(go env GOMODCACHE)/${mod}@${ver}" -maxdepth 1 -iname 'LICENSE*' -print -quit)"; \
		test -n "$own"; \
		mkdir -p "$notice/modules"; \
		install -m 0644 "$own" "$notice/LICENSE"; \
		go version -m "/out/${name}" | awk 'BEGIN { FS = "\t" } \
			$2 == "mod" { main_path = $3; main_version = $4; seen = "mod"; next } \
			$2 == "dep" { count++; path[count] = $3; version[count] = $4; seen = "dep"; next } \
			$2 == "=>" { if (seen == "dep" && $4 != "") { path[count] = $3; version[count] = $4 } else if (seen == "mod" && $4 != "") { main_path = $3; main_version = $4 }; next } \
			{ seen = "" } \
			END { if (main_path != "") print main_path " " main_version; for (i = 1; i <= count; i++) print path[i] " " version[i] }' | sort -u > "$notice/modules.txt"; \
		test -s "$notice/modules.txt" || { printf 'the build info of %s names no module\n' "$name" >&2; exit 1; }; \
		probe="/tmp/${name}-notice-mod"; rm -rf "$probe"; mkdir -p "$probe"; \
		( cd "$probe" \
			&& go mod init "courier/toolnotice/${name}" \
			&& GOFLAGS=-mod=mod go get "${pkg}@${ver}" \
			&& go list -deps -f '{{with .Module}}{{.Path}} {{.Version}}{{end}}' "${pkg}" | sort -u > "$probe/modules.txt" \
			&& go list -deps -f '{{with .Module}}{{if .Dir}}{{.Path}} {{.Dir}}{{end}}{{end}}' "${pkg}" | sort -u > "$probe/dirs.txt" \
		); \
		awk -v name="$name" 'FILENAME == ARGV[1] { build[$0] = 1; next } \
			{ resolution[$0] = 1 } \
			END { \
				for (module in build) if (!(module in resolution)) { printf "the module set linked into the %s binary disagrees with the resolution: %s is linked into the binary but not in the resolution\n", name, module; bad = 1 } \
				for (module in resolution) if (!(module in build)) { printf "the module set linked into the %s binary disagrees with the resolution: %s is in the resolution but not linked into the binary\n", name, module; bad = 1 } \
				exit bad }' "$notice/modules.txt" "$probe/modules.txt" >&2 || exit 1; \
		: > "$notice/notices.txt"; \
		while read -r mpath mdir; do \
			test -n "$mpath" || continue; \
			find "$mdir" -type f \( -iname 'license*' -o -iname 'copying*' -o -iname 'copyright*' -o -iname 'notice*' -o -iname 'patents*' -o -iname 'authors*' -o -iname 'contributors*' -o -iname 'legal*' \) -size +0c | sort > "$probe/files.txt"; \
			while read -r path; do \
				rel="${path#"$mdir"/}"; \
				install -Dm 0644 "$path" "$notice/modules/${mpath}/${rel}"; \
				printf '%s %s\n' "$mpath" "$rel" >> "$notice/notices.txt"; \
			done < "$probe/files.txt"; \
		done < "$probe/dirs.txt"; \
		sort -u "$notice/notices.txt" > "$probe/notices.sorted" && mv "$probe/notices.sorted" "$notice/notices.txt"; \
		awk -v name="$name" '{ sep = index($0, " "); if (sep == 0) next; module = substr($0, 1, sep - 1); path = module "/" substr($0, sep + 1); if (path in owner) { printf "the notice path %s of %s is written by module %s and by module %s\n", path, name, owner[path], module; exit 1 } owner[path] = module }' "$notice/notices.txt" >&2 || exit 1; \
		awk -v name="$name" 'FILENAME == ARGV[1] { modules[$1] = 1; next } \
			{ carried[$1] = 1 } \
			END { for (module in modules) if (!(module in carried)) { printf "no license or notice file for module %s of %s\n", module, name; bad = 1 } exit bad }' "$notice/modules.txt" "$notice/notices.txt" >&2 || exit 1; \
	}; \
	bake_tool controller-gen sigs.k8s.io/controller-tools/cmd/controller-gen sigs.k8s.io/controller-tools "${CONTROLLER_TOOLS_VERSION}"; \
	bake_tool helm helm.sh/helm/v4/cmd/helm helm.sh/helm/v4 "${HELM_VERSION}"

# Coordinator image: the bootstrap OpenCode runtime. The executor contract
# (BOOTSTRAP.md) requires courier-executor, git, ssh (the remote-read
# availability probe resolves ssh remotes through the ssh binary git
# invokes), and opencode in one image.
# Debian (not alpine) because the opencode npm package ships glibc binaries.
FROM node:26-bookworm-slim@sha256:91800df00693b328158b9ed5ed77eb28d63afdba500fed37789eed57dc17e214 AS coordinator
LABEL org.opencontainers.image.licenses="AGPL-3.0-only" \
      org.opencontainers.image.source="https://github.com/misospace/courier"
COPY LICENSE NOTICE /usr/share/doc/courier/
COPY LICENSES/Apache-2.0.txt /usr/share/doc/courier/LICENSES/Apache-2.0.txt
COPY --from=go-notices /notices/ /usr/share/doc/courier/third-party/go/

ARG OPENCODE_VERSION=1.18.31
# mise is pinned because the repository development bootstrap contract (#414)
# dispatches `mise run bootstrap` in the secure worker; the binary downloads at
# build time only, never at runtime. linux-x64 matches the amd64-only image
# builds.
ARG MISE_VERSION=v2026.10.17

RUN set -eux; \
	apt-get update && \
	apt-get install -y --no-install-recommends \
		ca-certificates \
		openssh-client \
		procps \
		wget \
		build-essential \
		libssl-dev \
		libcurl4-openssl-dev \
		libcurl4 \
		libexpat1-dev \
		libexpat1 \
		zlib1g-dev && \
	wget -qO /tmp/git.tar.gz https://github.com/git/git/archive/refs/tags/v2.47.3.tar.gz && \
	echo 'f61ffa245b9a353a8d32b1c6c22d92ccf9a888419edb850260ceb4ce1b2b3cae  /tmp/git.tar.gz' | sha256sum -c - && \
	mkdir -p /tmp/git-src && \
	tar -xzf /tmp/git.tar.gz -C /tmp/git-src --strip-components=1 && \
	install -d /usr/share/doc/courier/third-party/git && \
	install -m 0644 /tmp/git.tar.gz /usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz && \
	install -m 0644 /tmp/git-src/COPYING /usr/share/doc/courier/third-party/git/COPYING && \
	rm /tmp/git.tar.gz && \
	make -j"$(nproc)" -C /tmp/git-src prefix=/usr/local NO_GETTEXT=YesPlease NO_TCLTK=YesPlease all && \
	make -C /tmp/git-src prefix=/usr/local NO_GETTEXT=YesPlease NO_TCLTK=YesPlease install && \
	rm -rf /tmp/git-src && \
	mise_url="https://github.com/jdx/mise/releases/download/${MISE_VERSION}/mise-${MISE_VERSION}-linux-x64" && \
	wget -qO /tmp/mise "$mise_url" && \
	echo 'fe6dd17e68e09682b31d2e7bb7bb755d22636ac1af5d94621e300f2ca9e9fe8a  /tmp/mise' | sha256sum -c - && \
	install -m 0755 /tmp/mise /usr/local/bin/mise && \
	install -d /usr/share/doc/courier/third-party/mise && \
	wget -qO /usr/share/doc/courier/third-party/mise/LICENSE "https://raw.githubusercontent.com/jdx/mise/${MISE_VERSION}/LICENSE" && \
	test -s /usr/share/doc/courier/third-party/mise/LICENSE && \
	rm /tmp/mise && \
	apt-get purge -y --auto-remove \
		build-essential \
		libssl-dev \
		libcurl4-openssl-dev \
		zlib1g-dev \
		libexpat1-dev \
		wget && \
	apt-get clean && rm -rf /var/lib/apt/lists/* && \
	git_version="$(git version | awk '{print $3}')" && \
	if ! printf '%s\n%s\n' '2.41' "$git_version" | sort -V -C; then \
		echo "git >= 2.41 required, got $git_version" >&2; \
		exit 1; \
	fi && \
	npm install -g opencode-ai@${OPENCODE_VERSION} && \
	install -d /usr/share/doc/courier/third-party/opencode && \
	node -e 'const fs=require("fs");const path=require("path");const root=process.argv[1];for(const name of ["opencode-ai","opencode-linux-x64","opencode-linux-x64-baseline"]){const p=path.join(root,name);if(fs.existsSync(p)){for(const f of fs.readdirSync(p)){if(/^(license|notice|copying)(\.|$)/i.test(f)){fs.copyFileSync(path.join(p,f),path.join("/usr/share/doc/courier/third-party/opencode",name+"-"+f))}}}}' "$(npm root -g)" && \
	node -e 'const fs=require("fs");fetch("https://raw.githubusercontent.com/anomalyco/opencode/v"+process.argv[1]+"/LICENSE").then(async r=>{if(!r.ok)throw Error("OpenCode license HTTP "+r.status);fs.writeFileSync("/usr/share/doc/courier/third-party/opencode/LICENSE",await r.text())}).catch(e=>{console.error(e);process.exitCode=1})' "${OPENCODE_VERSION}" && \
	groupadd --gid 65532 courier && \
	useradd --create-home --uid 65532 --gid 65532 courier && \
	mkdir -p /workspace && chown courier:courier /workspace

COPY --from=binaries /workspace/courier-executor /usr/local/bin/courier-executor

USER 65532:65532
ENV HOME=/home/courier
WORKDIR /workspace

# Repository-specific toolchain image for lanes that need Go development
# tools. It is a separate target so the universal coordinator image remains
# the small bootstrap contract above.
FROM coordinator AS coordinator-go
ARG CONTROLLER_TOOLS_VERSION

USER root
RUN apt-get update && \
	apt-get install -y --no-install-recommends make && \
	apt-get clean && rm -rf /var/lib/apt/lists/* && \
	mkdir -p /courier-toolchain-cache && chown 65532:65532 /courier-toolchain-cache

COPY --from=toolchain /usr/local/go /usr/local/go
COPY --from=toolchain /out/controller-gen /usr/local/bin/controller-gen
COPY --from=toolchain /out/helm /usr/local/bin/helm
COPY --from=toolchain /out/notices/controller-gen /usr/share/doc/courier/third-party/controller-gen
COPY --from=toolchain /out/notices/helm /usr/share/doc/courier/third-party/helm

ENV PATH=/usr/local/go/bin:${PATH} \
	CONTROLLER_GEN=/usr/local/bin/controller-gen \
	GOMODCACHE=/courier-toolchain-cache/go-mod \
	GOCACHE=/courier-toolchain-cache/go-build \
	GOTOOLCHAIN=local

# The baked toolchain contract (#797): the approved development bootstrap
# contract dispatches `mise run bootstrap` inside the secure worker, whose
# network resolves nothing but the dependency cache, so the tools the
# repository's own pins name are installed here, at build time — mise tools
# into the data dir the devenv scripts pin mise to (COURIER_MISE_TOOLCHAIN_DIR
# default /usr/local/share/courier/mise-data; mise.lock verifies every
# download), and the repo-local tools hack/tools.sh installs (controller-gen,
# setup-envtest, from the Makefile pins) beside it with their pins file, so
# the contract's tools step resolves offline instead of running go install
# through the network black hole. The envtest asset store is baked beside
# them from the same Makefile pins, so the contract's setup-envtest step
# resolves offline. Images built from this Dockerfile therefore satisfy the
# contract hermetically; a deployment image without the bake keeps the
# networked fallbacks.
COPY Makefile /tmp/courier-toolchain/Makefile
COPY .mise/config.toml /tmp/courier-toolchain/.mise/config.toml
COPY .mise/mise.lock /tmp/courier-toolchain/.mise/mise.lock
RUN set -eux; \
	cd /tmp/courier-toolchain && \
	MISE_YES=1 MISE_DATA_DIR=/usr/local/share/courier/mise-data mise install --locked && \
	cg_pin="$(sed -n 's/^CONTROLLER_TOOLS_VERSION ?= //p' Makefile)" && \
	if [ -z "$cg_pin" ]; then echo "controller-gen gate: could not read CONTROLLER_TOOLS_VERSION from the Makefile" >&2; exit 1; fi && \
	if [ -z "${CONTROLLER_TOOLS_VERSION:-}" ]; then echo "controller-gen gate: the Dockerfile CONTROLLER_TOOLS_VERSION pin is empty" >&2; exit 1; fi && \
	if [ "$cg_pin" != "${CONTROLLER_TOOLS_VERSION}" ]; then echo "controller-gen gate: the Makefile pins $cg_pin but the Dockerfile pins ${CONTROLLER_TOOLS_VERSION}; both controller-gen installations and the baked notice tree must use one version" >&2; exit 1; fi && \
	se_pin="$(sed -n 's/^ENVTEST_VERSION ?= //p' Makefile)" && \
	k8s="$(sed -n 's/^ENVTEST_K8S_VERSION ?= //p' Makefile)" && \
	mkdir -p /usr/local/share/courier/tools/bin && \
	GOBIN=/usr/local/share/courier/tools/bin go install "sigs.k8s.io/controller-tools/cmd/controller-gen@${cg_pin}" && \
	GOBIN=/usr/local/share/courier/tools/bin go install "sigs.k8s.io/controller-runtime/tools/setup-envtest@${se_pin}" && \
	printf 'controller-gen %s\nsetup-envtest %s\n' "$cg_pin" "$se_pin" > /usr/local/share/courier/tools/.tool-pins && \
	XDG_DATA_HOME=/usr/local/share/courier/envtest-store /usr/local/share/courier/tools/bin/setup-envtest use "${k8s}" && \
	chmod -R a+rX /usr/local/share/courier && \
	rm -rf /tmp/courier-toolchain /root/.cache /root/.local /home/courier/.local/state /courier-toolchain-cache/go-mod /courier-toolchain-cache/go-build /usr/local/share/courier/mise-data/downloads
# The bake's mise install runs as root with the task user's HOME, so its
# state tree (trusted-configs registry included) lands root-owned under
# /home/courier/.local/state — a task user's later trust write is refused
# EACCES and the whole bootstrap dies behind an opaque exit 1. Removing the
# tree lets mise recreate it under the runtime uid at first use; the devenv
# wiring also redirects XDG_STATE_HOME for defense in depth.

USER 65532:65532

# Harness image: the secure topology's control, worker, and broker binaries
# on the coordinator base (git + ca-certificates; no opencode usage). One
# image for all three components keeps the release unit single. harness-go
# layers the same binaries onto the Go toolchain base for lanes that select
# a Go runtime.
FROM coordinator AS harness

COPY --from=binaries /workspace/courier-control /usr/local/bin/courier-control
COPY --from=binaries /workspace/courier-worker /usr/local/bin/courier-worker
COPY --from=binaries /workspace/courier-broker /usr/local/bin/courier-broker

USER 65532:65532

# Secure Go toolchain image: the harness topology binaries on the
# coordinator-go base, so a lane that selects a Go runtime provisions its
# secure workers too. A worker image selected this way must carry
# /usr/local/bin/courier-worker; this stage is the published contract.
FROM coordinator-go AS harness-go

COPY --from=binaries /workspace/courier-control /usr/local/bin/courier-control
COPY --from=binaries /workspace/courier-worker /usr/local/bin/courier-worker
COPY --from=binaries /workspace/courier-broker /usr/local/bin/courier-broker

USER 65532:65532

# Manager image: distroless, the manager binary plus the read-only
# dependency cache server (courier-dependency-cache) and the standalone
# operator console (courier-console) — the deployment-level trusted
# infrastructure binaries. Kept last so a bare `docker build .`
# produces the operator image; build paths still pass --target explicitly.
FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5 AS manager
LABEL org.opencontainers.image.licenses="AGPL-3.0-only" \
      org.opencontainers.image.source="https://github.com/misospace/courier"
COPY LICENSE NOTICE /usr/share/doc/courier/
COPY LICENSES/Apache-2.0.txt /usr/share/doc/courier/LICENSES/Apache-2.0.txt
COPY --from=go-notices /notices/ /usr/share/doc/courier/third-party/go/

WORKDIR /
COPY --from=binaries /workspace/manager .
COPY --from=binaries /workspace/courier-dependency-cache /usr/local/bin/courier-dependency-cache
COPY --from=binaries /workspace/courier-console /usr/local/bin/courier-console
USER 65532:65532

ENTRYPOINT ["/manager"]
