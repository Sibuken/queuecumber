.PHONY: verify-001
verify-001:
	python3 tools/check_contracts.py
	python3 -m tests.recovery.verify

.PHONY: verify-002
verify-002:
	python3 tools/check_contracts.py
	python3 -m tests.runtime.verify

.PHONY: verify-003
verify-003:
	python3 tools/check_contracts.py
	python3 -m tests.workflow.verify

.PHONY: verify-004
verify-004:
	python3 tools/check_contracts.py
	python3 -m tests.scheduling.verify

.PHONY: verify-005
verify-005:
	python3 tools/check_contracts.py
	python3 -m tests.control.verify

.PHONY: verify-006
verify-006:
	python3 tools/check_contracts.py
	python3 -m tests.observability.verify

.PHONY: test-compose test-k8s
test-compose:
	.venv/bin/python -m tests.release.rollout compose
test-k8s:
	.venv/bin/python -m tests.release.rollout k8s

.PHONY: test-adapters build-watcher
build-watcher:
	cargo build --locked --bin queuecumber

test-adapters: build-watcher
	PYTHONPATH=python:. .venv/bin/python -m tests.release.adapters

.PHONY: test-faults
test-faults:
	PYTHONPATH=python:. .venv/bin/python -m tests.release.faults

.PHONY: bench soak bench-smoke
bench soak:
	PYTHONPATH=python:. .venv/bin/python -m bench.load $@
bench-smoke:
	PYTHONPATH=python:. .venv/bin/python -m bench.load smoke

.PHONY: verify-007 test-supply test-observers test-recovery-latency
test-supply:
	mkdir -p reports
	.venv/bin/python tools/supply.py > reports/inventory.json
	PYTHONPATH=python:. .venv/bin/python -m pytest -q tests/release/test_supply.py tests/release/test_restore.py tests/release/test_outbox.py tests/release/test_package_publish.py bench

test-observers:
	PYTHONPATH=python:. .venv/bin/python -m bench.observers
test-recovery-latency:
	PYTHONPATH=python:. .venv/bin/python -m bench.recovery

verify-007:
	PYTHONPATH=python:. .venv/bin/python -m bench.verify

.PHONY: locks check-locks lint format check-package
locks:
	uv lock
	uv lock --project examples
	python3 tools/locks.py
check-locks:
	uv lock --check
	uv lock --project examples --check
	python3 tools/locks.py --check
lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .
	.venv/bin/pyrefly check
	cargo fmt --all -- --check
format:
	.venv/bin/ruff check --fix .
	.venv/bin/ruff format .
	cargo fmt --all
check-package:
	.venv/bin/python tools/check_package.py

.PHONY: test-tutorial docs
test-tutorial:
	python3 tools/check_tutorial.py
docs:
	npm --prefix docs run build
	npm --prefix docs test

.PHONY: test-backends
test-backends:
	python3 -m tests.backends.verify

.PHONY: test-restore
test-restore:
	PYTHONPATH=python:. .venv/bin/python -m tests.release.restore

.PHONY: test-pitr
test-pitr:
	PYTHONPATH=python:. .venv/bin/python -m tests.release.pitr

.PHONY: bench-cold
bench-cold: build-watcher
	PYTHONPATH=python:. .venv/bin/python -m bench.cold

.PHONY: test-examples bench-examples
test-examples:
	uv sync --project examples --locked
	.venv/bin/pyrefly check --python-interpreter-path examples/.venv/bin/python --project-excludes "examples/.venv/**" examples
	.venv/bin/python -m pytest -q tests/recovery/test_examples.py
	examples/.venv/bin/python -m examples.stack check

bench-examples:
	uv run --project examples --locked python -m examples.stack bench $(BENCH_ARGS)

.PHONY: bench-orders
bench-orders:
	uv run --project examples --locked python -m examples.benchmark.orders.run $(BENCH_ARGS)

.PHONY: bench-orders-scale
bench-orders-scale:
	for processes in 1 2 4 8; do $(MAKE) bench-orders BENCH_ARGS="$(BENCH_ARGS) --processes $$processes" || exit 1; done

.PHONY: bench-claim-burst
bench-claim-burst:
	PYTHONPATH=python:. .venv/bin/python -m bench.claim_burst

.PHONY: bench-postgres
bench-postgres:
	PYTHONPATH=python:. .venv/bin/python -m bench.postgres

.PHONY: bench-postgres-burst
bench-postgres-burst:
	PYTHONPATH=python:. .venv/bin/python -m bench.postgres_burst

.PHONY: bench-postgres-scale
bench-postgres-scale:
	PYTHONPATH=python:. .venv/bin/python -m bench.postgres_burst --workers 2 4 8

.PHONY: bench-capacity
bench-capacity:
	PYTHONPATH=python:. .venv/bin/python -m bench.capacity $(BENCH_ARGS)

.PHONY: bench-scaling
bench-scaling:
	PYTHONPATH=python:. .venv/bin/python -m bench.scaling $(BENCH_ARGS)

.PHONY: bench-workflow-signals
bench-workflow-signals:
	PYTHONPATH=python:. .venv/bin/python -m bench.workflow_signals
