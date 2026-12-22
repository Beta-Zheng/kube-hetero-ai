GO ?= go
PYTHON ?= python3
PYTEST ?= pytest

.PHONY: help lint test-unit test-race verify-mock test-chaos bench-plot kb-pack

help:
	@echo "KubeHetero-AI Test, Cluster E2E & Docs Pipeline"
	@echo "  make lint         - Go vet + Python syntax/compile checks"
	@echo "  make test-unit    - Agent and benchmark pytest + Gateway/Controller unit tests"
	@echo "  make test-race    - Gateway & Controller go test -race -count=1 -v ./..."
	@echo "  make verify-mock  - End-to-end mock verification (REQUIRES_CLUSTER)"
	@echo "  make test-chaos   - Circuit-breaker & switchover race probes (REQUIRES_CLUSTER)"
	@echo "  make bench-plot   - Regenerate benchmark charts from benchmark/results/"
	@echo "  make kb-pack      - Pack verified docs/kb/ into docs/kb/04-导出与沙盒/notebook-pack.md"

lint:
	cd gateway && $(GO) vet ./...
	cd controller && $(GO) vet ./...
	$(PYTHON) -m py_compile agent/managed_engine.py agent/test_managed_engine.py agent/hetero_node_agent.py agent/test_hetero_node_agent.py \
		agent/metax_probe.py agent/test_metax_probe.py \
		benchmark/*.py benchmark/plot/*.py benchmark/runners/cluster/*.py benchmark/runners/cluster/four_gpu/*.py benchmark/runners/models/*.py

test-unit:
	$(PYTEST) -v agent/test_hetero_node_agent.py agent/test_managed_engine.py agent/test_metax_probe.py benchmark/test_routing_comparison.py benchmark/test_experiment_checks.py benchmark/test_four_gpu.py
	cd gateway && $(GO) test -count=1 -v ./...
	cd controller && $(GO) test -count=1 -v ./...

test-race:
	cd gateway && $(GO) test -race -count=1 -v ./...
	cd controller && $(GO) test -race -count=1 -v ./...

verify-mock:
	@if ! command -v kubectl >/dev/null 2>&1 || ! kubectl cluster-info >/dev/null 2>&1; then \
		echo "[REQUIRES_CLUSTER] No reachable Kubernetes cluster. Run deploy/scripts/verify_gateway.sh inside a K8s environment."; \
		exit 2; \
	fi
	bash deploy/scripts/verify_gateway.sh

test-chaos:
	@if ! command -v kubectl >/dev/null 2>&1 || ! kubectl cluster-info >/dev/null 2>&1; then \
		echo "[REQUIRES_CLUSTER] No reachable Kubernetes cluster. Showing switchover probe DRY_RUN plan:"; \
		DRY_RUN=1 bash deploy/e2e/probe_switchover_race.sh; \
		exit 2; \
	fi
	bash deploy/e2e/run_breaker.sh
	bash deploy/e2e/probe_switchover_race.sh

bench-plot:
	$(PYTHON) benchmark/plot/plot_charts.py
	$(PYTHON) benchmark/plot/plot_qwen4.py

kb-pack:
	$(PYTHON) deploy/scripts/pack_notebook_kb.py
