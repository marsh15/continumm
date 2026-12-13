PYTHON_VERSION ?= 3.13

.PHONY: bootstrap dev dev-web check format-check lint typecheck test test-target test-integration test-faults demo-local test-edge edge-check edge-format-check migrate-up migrate-down smoke-hosted smoke-sandbox sandbox-crash-fixture sandbox-observe sandbox-cleanup test-ui test-e2e openapi frontend-install frontend-openapi-check edge-install build build-package build-frontend build-container eval-live eval-corpus benchmark export restore-check test-db demo-db

bootstrap:
	uv sync --locked --python $(PYTHON_VERSION)
	cd frontend && npm ci
	$(MAKE) edge-install

dev:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api

dev-web:
	cd frontend && npm run dev

check: format-check lint typecheck test test-ui edge-format-check edge-check test-edge

format-check:
	uv run --locked --python $(PYTHON_VERSION) ruff format --check src tests migrations

lint:
	uv run --locked --python $(PYTHON_VERSION) ruff check src tests migrations

typecheck:
	uv run --locked --python $(PYTHON_VERSION) mypy

test:
	uv run --locked --python $(PYTHON_VERSION) python scripts/run_tests.py -q

test-target:
	@test -n "$(TARGET)" || (echo "Usage: make test-target TARGET=tests/path.py" >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python scripts/run_tests.py -q "$(TARGET)"

eval-live:
	@test "$(PROVIDER)" = "openai" -o "$(PROVIDER)" = "anthropic" || (echo "Usage: make eval-live PROVIDER=openai|anthropic" >&2; exit 2)
	@uv run --locked --python $(PYTHON_VERSION) python scripts/eval_live.py --provider "$(PROVIDER)" \
	  $(if $(ACCOUNT_ID),--account-id "$(ACCOUNT_ID)",) \
	  $(if $(PYTHON_RUN_ID),--python-run-id "$(PYTHON_RUN_ID)",) \
	  $(if $(NODE_RUN_ID),--node-run-id "$(NODE_RUN_ID)",) \
	  $(if $(filter execute,$(EVAL_MODE)),--execute-live,) \
	  $(if $(filter observe,$(EVAL_MODE)),--observe-only,) \
	  $(if $(filter 1,$(ALLOW_MODEL_CHARGES)),--allow-model-charges,) \
	  $(if $(filter 1,$(ALLOW_OPERATOR_SANDBOX)),--allow-operator-sandbox,) \
	  $(if $(EVAL_MAX_JOBS),--max-jobs "$(EVAL_MAX_JOBS)",) \
	  $(if $(EVAL_MAX_SECONDS),--max-seconds "$(EVAL_MAX_SECONDS)",) \
	  $(if $(HIDDEN_SUITES),--hidden-suites "$(HIDDEN_SUITES)",) \
	  $(if $(EVAL_REPORT),--output "$(EVAL_REPORT)",)

test-integration:
	uv run --locked --python $(PYTHON_VERSION) python scripts/run_tests.py -q tests/integration

test-db:
	uv run --locked --python $(PYTHON_VERSION) python scripts/test_db.py $(TARGET)

demo-db:
	uv run --locked --python $(PYTHON_VERSION) python scripts/test_db.py --run python scripts/demo_local.py

test-faults:
	@test "$(CONFIRM_DISPOSABLE_FAULT_DATABASES)" = "1" || (echo "Set CONFIRM_DISPOSABLE_FAULT_DATABASES=1 only for a dedicated disposable PostgreSQL cluster." >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python scripts/fault_matrix.py

demo-local:
	@test "$(CONFIRM_DISPOSABLE_FAULT_DATABASES)" = "1" || (echo "This target resets and drops its local PostgreSQL test databases. Set CONFIRM_DISPOSABLE_FAULT_DATABASES=1 only when both configured databases are disposable." >&2; exit 2)
	@test -n "$$CONTINUUM_CHECKPOINT_D_TEST_DATABASE_URL" || (echo "Set CONTINUUM_CHECKPOINT_D_TEST_DATABASE_URL to loopback PostgreSQL database continuum_checkpoint_d_test." >&2; exit 2)
	@test -n "$$CONTINUUM_T22_TEST_DATABASE_URL" || (echo "Set CONTINUUM_T22_TEST_DATABASE_URL to loopback PostgreSQL database continuum_t22_test." >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python scripts/demo_local.py

test-edge:
	npm --prefix tools/edge test

edge-check:
	npm --prefix tools/edge run check

edge-format-check:
	npm --prefix tools/edge exec -- deno fmt --check --config supabase/functions/wake-dispatch/deno.json supabase/functions/github-ingress supabase/functions/wake-dispatch supabase/functions/github-delivery-recovery

edge-install:
	npm ci --prefix tools/edge

migrate-up:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.migrations upgrade head

migrate-down:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.migrations downgrade base

smoke-hosted:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.connectivity.smoke

smoke-sandbox:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.sandbox.smoke lifecycle

sandbox-crash-fixture:
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.sandbox.smoke crash-fixture

sandbox-observe:
	@test -n "$(NAME)" || (echo "Usage: make sandbox-observe NAME=continuum-t04-<uuid> [PROCESS_ID=<id>]" >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.sandbox.smoke observe --name "$(NAME)" $(if $(PROCESS_ID),--process-id "$(PROCESS_ID)",)

sandbox-cleanup:
	@test -n "$(NAME)" || (echo "Usage: make sandbox-cleanup NAME=continuum-t04-<uuid>" >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python -m continuum_api.sandbox.smoke cleanup --name "$(NAME)"

frontend-install:
	cd frontend && npm ci

openapi:
	uv run --locked --python $(PYTHON_VERSION) python scripts/export_openapi.py
	cd frontend && npm run generate:api

frontend-openapi-check: frontend-install
	uv run --locked --python $(PYTHON_VERSION) python scripts/export_openapi.py --check
	cd frontend && npm run check:api

test-ui: frontend-openapi-check
	cd frontend && npm run typecheck && npm run test -- --run

test-e2e: build-frontend
	cd frontend && npm run test:e2e

build: build-package build-frontend build-container

build-package:
	uv build --out-dir dist

build-frontend: frontend-openapi-check
	cd frontend && npm run build

build-container:
	docker build --tag continuum-api:local .

benchmark:
	@test "$(CONFIRM_DISPOSABLE_BENCHMARK_DATABASE)" = "1" || (echo "Set CONFIRM_DISPOSABLE_BENCHMARK_DATABASE=1 for a disposable continuum_t22_test database." >&2; exit 2)
	CONTINUUM_RUN_BENCHMARK=1 uv run --locked --python $(PYTHON_VERSION) python scripts/run_tests.py -q tests/benchmarks/test_queue_benchmark.py

eval-corpus:
	uv run --locked --python $(PYTHON_VERSION) python scripts/eval_corpus.py

export:
	@test -n "$(OWNER_ID)" || (echo "Usage: make export OWNER_ID=<account-uuid>" >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python scripts/export_restore.py export --owner-id "$(OWNER_ID)"

restore-check:
	@test -n "$(FILE)" || (echo "Usage: make restore-check FILE=<encrypted-export.cpx>" >&2; exit 2)
	uv run --locked --python $(PYTHON_VERSION) python scripts/export_restore.py restore-check --file "$(FILE)"
