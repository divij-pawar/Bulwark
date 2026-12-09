# Bulwark — common tasks. `make help` lists them.
export GOFLAGS := -buildvcs=false
BIN := bin/bulwark
COMPOSE := docker compose

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

## --- build & test -------------------------------------------------------------
.PHONY: build test race bench lint proto dashboard
build: ## Build the bulwark binary
	go build -o $(BIN) ./cmd/bulwark

test: ## Unit tests
	go test ./...

race: ## Unit tests with the race detector
	go test -race -count=1 ./...

bench: ## Micro-benchmarks (pre-trade pipeline, position math, fixed-point)
	go test -run xxx -bench . -benchmem -benchtime 3s -cpu 1,4,8 ./internal/pretrade ./internal/ledger ./internal/domain

lint: ## golangci-lint
	golangci-lint run ./...

# Generated code is formatted by the Go that built the plugins, so build them
# with the go.mod version (as CI does) to keep gen/ byte-identical.
PROTO_BIN := $(CURDIR)/.bin/proto
PROTO_GO  := go$(shell go list -m -f '{{.GoVersion}}')

proto: ## Regenerate protobuf code with the pinned generators
	GOBIN=$(PROTO_BIN) GOTOOLCHAIN=$(PROTO_GO) go install github.com/bufbuild/buf/cmd/buf@v1.47.2
	GOBIN=$(PROTO_BIN) GOTOOLCHAIN=$(PROTO_GO) go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.35.2
	GOBIN=$(PROTO_BIN) GOTOOLCHAIN=$(PROTO_GO) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
	PATH=$(PROTO_BIN):$$PATH buf lint && PATH=$(PROTO_BIN):$$PATH buf generate

dashboard: ## Regenerate the Grafana dashboard JSON
	python3 scripts/gen-dashboard.py

## --- run ------------------------------------------------------------------------
.PHONY: demo up down logs seed
demo: build ## Everything in one process, no dependencies
	$(BIN) demo

up: ## Start the full stack (Kafka x3, Postgres, Redis, services, Prometheus, Grafana, Jaeger)
	$(COMPOSE) up -d --build --wait
	@echo "Grafana http://localhost:3000  Prometheus http://localhost:9090  Jaeger http://localhost:16686"

down: ## Stop the stack and delete its data
	$(COMPOSE) down -v

logs: ## Tail service logs
	$(COMPOSE) logs -f gateway engine admin simulator

seed: ## Fund 10,000 accounts with 100,000 each
	curl -fsS -XPOST -H 'X-API-Key: dev-operator-key' localhost:7090/v1/seed \
	  -d '{"prefix":"acct","accounts":10000,"collateral":"100000"}'; echo

## --- verify ----------------------------------------------------------------------
.PHONY: e2e e2e-demo loadtest replay chaos costsim bench-report
e2e: build ## End-to-end suite against the running stack
	$(BIN) e2e

e2e-demo: build ## End-to-end suite against in-process demo mode
	@$(BIN) demo -accounts 200 -rps 300 > /dev/null 2>&1 & echo $$! > .demo.pid; \
	$(BIN) e2e; rc=$$?; kill `cat .demo.pid`; rm -f .demo.pid; exit $$rc

RPS ?= 2000
loadtest: build ## 60s open-loop load (RPS=2000 by default)
	$(BIN) loadgen -rps $(RPS) -duration 60s -prices-url http://localhost:7095/v1/prices

replay: build ## Rebuild state from the log and diff it against Postgres
	$(BIN) replay

chaos: build ## Kill an engine replica mid-stream and measure the processing gap
	$(BIN) chaos -duration 60s -action "20s=docker kill bulwark-engine-1" -action "40s=docker start bulwark-engine-1"

costsim: build ## Simulated autoscaling cost (pass CAPACITY=<measured fills/s per replica>)
	$(BIN) costsim -capacity $(CAPACITY)

bench-report: build ## Run every benchmark and regenerate docs/benchmarks.md
	./scripts/bench-report.sh

## --- deploy ----------------------------------------------------------------------
.PHONY: k8s-render tf-validate
k8s-render: ## Render the local Kubernetes overlay
	kubectl kustomize deploy/k8s/overlays/local

tf-validate: ## terraform fmt + validate
	cd deploy/terraform/aws && terraform fmt -check -recursive && terraform init -backend=false -input=false >/dev/null && terraform validate
