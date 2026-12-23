# Courier operator Makefile.

IMG ?= ghcr.io/misospace/courier:latest
EXECUTOR_IMG ?= ghcr.io/misospace/courier-opencode:latest
HARNESS_IMG ?= ghcr.io/misospace/courier-harness:latest
TOOLCHAIN_IMG ?= ghcr.io/misospace/courier-go:latest
OPENCODE_VERSION ?= 1.18.31

# Tool versions.
CONTROLLER_TOOLS_VERSION ?= v0.16.5
ENVTEST_VERSION ?= release-0.25
ENVTEST_K8S_VERSION ?= 1.37.0
GOVULNCHECK_VERSION ?= v1.10.0
STATICCHECK_VERSION ?= v0.8.2
# Pinned openai/codex app-server release replayed by the CI protocol
# compatibility test (internal/extcap/codex_compat_test.go).
CODEX_APP_SERVER_VERSION ?= rust-v0.177.4
CODEX_APP_SERVER_SHA256 ?= bea52a00b5bc9964e476425c604df5eae39de9ab517c456e1b25fb3a4a64a671

LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
SETUP_ENVTEST ?= $(LOCALBIN)/setup-envtest
GOVULNCHECK ?= $(LOCALBIN)/govulncheck
STATICCHECK ?= $(LOCALBIN)/staticcheck

.PHONY: all
all: build

##@ Development

.PHONY: manifests
manifests: controller-gen sync-observability-assets ## Generate CRDs into the Helm chart and the RBAC reference into config/.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd \
		paths="./..." \
		output:crd:artifacts:config=charts/courier/crd-manifests \
		output:rbac:artifacts:config=config/rbac

.PHONY: generate
generate: controller-gen ## Generate deepcopy code.
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: sync-observability-assets
sync-observability-assets: ## Copy canonical observability assets into the chart.
	sh hack/sync-observability-assets.sh

.PHONY: fmt
fmt: ## Run go fmt.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet.
	go vet ./...

.PHONY: test
test: manifests generate fmt vet ## Run tests.
	go test -race ./... -coverprofile cover.out

.PHONY: envtest
envtest: setup-envtest ## Download Kubernetes assets for envtest.
	@KUBEBUILDER_ASSETS=$$($(SETUP_ENVTEST) use -p path $(ENVTEST_K8S_VERSION)) \
		go test -race ./internal/controller -coverprofile cover.out

.PHONY: govulncheck
govulncheck: $(LOCALBIN) ## Run the Go vulnerability scanner.
	GOBIN=$(LOCALBIN) go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	$(GOVULNCHECK) ./...

.PHONY: staticcheck
staticcheck: $(LOCALBIN) ## Run the Go static analyzer over all packages.
	GOBIN=$(LOCALBIN) go install honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION)
	$(STATICCHECK) -checks "SA*,U1000" ./...

.PHONY: ci-gating-test
ci-gating-test: ## Run the image-gating truth table and the Docker build-context guard.
	bash hack/test-ci-images-gating.sh

.PHONY: packaging-test
packaging-test: ## Run the corresponding-source packaging harness.
	bash hack/test-package-corresponding-source.sh

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build the manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run the manager against the current kubeconfig.
	go run ./cmd/main.go

.PHONY: docker-build
docker-build: ## Build the operator image.
	docker build --target manager -t $(IMG) .

.PHONY: docker-build-coordinator
docker-build-coordinator: ## Build the bootstrap coordinator image (courier-executor + git + opencode).
	docker build --target coordinator --build-arg OPENCODE_VERSION=$(OPENCODE_VERSION) -t $(EXECUTOR_IMG) .

.PHONY: docker-build-coordinator-go
docker-build-coordinator-go: ## Build the Go-capable dogfood coordinator image.
	docker build --target coordinator-go --build-arg OPENCODE_VERSION=$(OPENCODE_VERSION) -t $(TOOLCHAIN_IMG) .

.PHONY: docker-build-harness
docker-build-harness: ## Build the secure harness image (courier-control + courier-worker + courier-broker).
	docker build --target harness -t $(HARNESS_IMG) .

##@ Dependencies

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

.PHONY: controller-gen
controller-gen: $(LOCALBIN) ## Install controller-gen into ./bin.
	@test -x $(CONTROLLER_GEN) || \
		GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)

.PHONY: setup-envtest
setup-envtest: $(LOCALBIN) ## Install setup-envtest into ./bin.
	@test -x $(SETUP_ENVTEST) || \
		GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(ENVTEST_VERSION)
