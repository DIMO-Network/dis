
.PHONY: clean run build install dep test lint lint-benthos lint-benthos-prod format docker test-benthos tools-golangci-lint config-gen generate

SHELL := /bin/sh
PATHINSTBIN = $(abspath ./bin)
export PATH := $(PATHINSTBIN):$(PATH)

BIN_NAME					?= dis
DEFAULT_INSTALL_DIR			:= $(go env GOPATH)/bin
DEFAULT_ARCH				:= $(shell go env GOARCH)
DEFAULT_GOOS				:= $(shell go env GOOS)
ARCH						?= $(DEFAULT_ARCH)
GOOS						?= $(DEFAULT_GOOS)
INSTALL_DIR					?= $(DEFAULT_INSTALL_DIR)
.DEFAULT_GOAL := run

VERSION   := $(shell git describe --tags 2>/dev/null || echo "v0.0.0")
VER_CUT   := $(shell echo $(VERSION) | cut -c2-)

# List of supported GOOS and GOARCH
GOOS_LIST := linux darwin
GOARCH_LIST := amd64 arm64

# Dependency versions
GOLANGCI_VERSION   = latest
MOCKGEN_VERSION    = $(shell go list -m -f '{{.Version}}' go.uber.org/mock)
PROMETHEUS_VERSION = 2.47.0

help:
	@echo "\nSpecify a subcommand:\n"
	@grep -hE '^[0-9a-zA-Z_-]+:.*?## .*$$' ${MAKEFILE_LIST} | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[0;36m%-20s\033[m %s\n", $$1, $$2}'
	@echo ""

build:
	@CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(ARCH) \
		go build -o bin/$(BIN_NAME) ./

build-all:## Build target for all supported GOOS and GOARCH
	@for goos in $(GOOS_LIST); do \
		for goarch in $(GOARCH_LIST); do \
			echo "Building for $$goos/$$goarch..."; \
			CGO_ENABLED=0 GOOS=$$goos GOARCH=$$goarch \
			go build -o bin/$(BIN_NAME)-$$goos-$$goarch ./; \
		done \
	done

clean:
	@rm -rf bin

install: build
	@install -d $(INSTALL_DIR)
	@rm -f $(INSTALL_DIR)/benthos
	@cp bin/* $(INSTALL_DIR)/

dep:
	@go mod tidy

test: test-go test-benthos test-prometheus-alerts test-prometheus-rules ## Run all tests

test-go: ## Run Go tests
	@go test ./...

test-integration: build ## Run integration tests (requires Docker/Podman)
	docker compose -f docker-compose.integration.yaml up -d --wait
	go test -tags integration -count=1 -timeout 600s ./tests/integration/... -v; \
	status=$$?; \
	docker compose -f docker-compose.integration.yaml down -v; \
	exit $$status

test-benthos: build ## Run Benthos tests
	dis test --log debug -r ./tests/benthos/resources_mock.yaml ./tests/benthos/*_test.yaml

test-prometheus-prepare: ## Prepare Prometheus alert files for testing
	@mkdir -p ./charts/dis/tests
	@sed "s/{{ .Release.Namespace }}/dev/g" ./charts/dis/templates/alerts.yaml | sed 's/{{.*}}//g' > ./tests/prom/alerts-modified.yaml

test-prometheus-alerts: test-prometheus-prepare ## Check Prometheus alert rules
	@promtool check rules ./tests/prom/alerts-modified.yaml

test-prometheus-rules: test-prometheus-prepare ## Run Prometheus rules tests
	@promtool test rules ./tests/prom/rules-tests.yaml

LINT_BENTHOS_ENV = CLICKHOUSE_HOST="" CLICKHOUSE_PORT="" CLICKHOUSE_DIMO_DATABASE="" CLICKHOUSE_INDEX_DATABASE="" CLICKHOUSE_USER="" CLICKHOUSE_PASSWORD="" \
	PARQUET_BUCKET="" BLOB_BUCKET="" S3_AWS_REGION="" S3_AWS_ACCESS_KEY_ID="" S3_AWS_SECRET_ACCESS_KEY=""
LINT_BENTHOS_FILES = ./charts/dis/files/resources.yaml ./charts/dis/files/config.yaml ./charts/dis/files/streams/*
# The image tag prod runs; buildpushtagged.yml builds it from git tag v<tag>.
PROD_IMAGE_TAG = $(shell awk '/^image:/{f=1;next} /^[^ ]/{f=0} f && $$1=="tag:"{print $$2; exit}' charts/dis/values-prod.yaml)

lint-benthos: build  ## Run Benthos linter
	@$(LINT_BENTHOS_ENV) dis lint -r $(LINT_BENTHOS_FILES)

# Argo syncs charts/dis to prod on every merge to main, but the prod image only
# changes when a v* tag is built. So the chart's Benthos config must also lint
# with the binary prod runs today, or the next pod (re)start crash-loops on an
# unknown field. A config change that needs new code ships after the image.
# The tag is fetched with --depth=1 only in a clone that is already shallow
# (CI), so a developer's full clone stays full.
lint-benthos-prod: ## Lint the chart's Benthos config with the binary prod runs (values-prod.yaml image.tag)
	@set -e; tag="v$(PROD_IMAGE_TAG)"; src="$(PATHINSTBIN)/prod-src/$$tag"; \
	if ! git rev-parse -q --verify "refs/tags/$$tag" >/dev/null; then \
		depth=""; [ "$$(git rev-parse --is-shallow-repository)" = true ] && depth="--depth=1"; \
		git fetch -q --no-tags $$depth origin "refs/tags/$$tag:refs/tags/$$tag"; \
	fi; \
	if [ ! -f "$$src/main.go" ]; then mkdir -p "$$src" && git archive "$$tag" | tar -x -C "$$src"; fi; \
	(cd "$$src" && CGO_ENABLED=0 go build -o "$(PATHINSTBIN)/dis-prod-$$tag" ./); \
	echo "Linting chart Benthos config with dis $$tag, the prod image (values-prod.yaml image.tag)"; \
	$(LINT_BENTHOS_ENV) "$(PATHINSTBIN)/dis-prod-$$tag" lint -r $(LINT_BENTHOS_FILES)
lint: lint-benthos ## Run linter for benthos config and go code
	golangci-lint version
	@golangci-lint run --timeout=30m

format:
	@golangci-lint run --fix

docker: dep
	@docker build -f ./docker/dockerfile . -t dimozone/$(BIN_NAME):$(VER_CUT)
	@docker tag dimozone/$(BIN_NAME):$(VER_CUT) dimozone/$(BIN_NAME):latest

tools-prometheus: ## Install Prometheus and promtool
	@echo "Installing Prometheus $(PROMETHEUS_VERSION) for $(GOOS)/$(ARCH)"
	@mkdir -p $(PATHINSTBIN)
	@curl -L -o prometheus.tar.gz https://github.com/prometheus/prometheus/releases/download/v$(PROMETHEUS_VERSION)/prometheus-$(PROMETHEUS_VERSION).$(GOOS)-$(ARCH).tar.gz
	@tar -xzf prometheus.tar.gz
	@cp prometheus-$(PROMETHEUS_VERSION).$(GOOS)-$(ARCH)/promtool $(PATHINSTBIN)/
	@rm -rf prometheus-$(PROMETHEUS_VERSION).$(GOOS)-$(ARCH)* prometheus.tar.gz
	@echo "Prometheus tools installed successfully in $(PATHINSTBIN)"

tools-golangci-lint:
	@mkdir -p $(PATHINSTBIN)
	curl -sSfL https://golangci-lint.run/install.sh | sh -s -- -b $(PATHINSTBIN) $(GOLANGCI_VERSION)

tools-mockgen: ## install mockgen tool
	@mkdir -p $(PATHINSTBIN)
	GOBIN=$(PATHINSTBIN) go install go.uber.org/mock/mockgen@$(MOCKGEN_VERSION)

tools: tools-golangci-lint tools-mockgen tools-prometheus## Install all tools

generate: ## Run all generate commands
	@go generate ./...
