# VGI-Go Makefile
#
# Builds the example VGI worker binary and runs integration tests against
# the DuckDB VGI extension checkout at $(VGI_DIR) (default ../vgi).
#
# Usage:
#   make build                  Build the worker binary
#   make test                   Run all integration tests (release build)
#   make test BUILD_TYPE=debug  Run all integration tests (debug build)
#   make test-single TEST=...   Run a single test file
#   make test-http              Run all tests over HTTP transport
#   make test-all               Run both stdio and HTTP tests
#   make fmt                    Format all Go source files
#   make vet                    Run go vet static analysis
#   make lint                   Run golangci-lint (requires golangci-lint in PATH)
#   make test-unit              Run pure-Go unit tests with coverage
#   make clean                  Remove the built binary

# Output binary name.
BINARY       := vgi-example-worker-go

# Go package containing the worker entrypoint.
CMD          := ./cmd/vgi-example-worker

# Versioned-example worker binaries + packages (mirror vgi-python's
# vgi-example-versioned-worker / vgi-example-versioned-tables-worker so the
# require-env VGI_VERSIONED_WORKER / VGI_VERSIONED_TABLES_WORKER test files
# run against the Go SDK too).
VERSIONED_BINARY        := vgi-example-versioned-worker-go
VERSIONED_CMD           := ./cmd/vgi-example-versioned-worker
VERSIONED_TABLES_BINARY := vgi-example-versioned-tables-worker-go
VERSIONED_TABLES_CMD    := ./cmd/vgi-example-versioned-tables-worker
ATTACH_OPTIONS_BINARY   := vgi-example-attach-options-worker-go
ATTACH_OPTIONS_CMD      := ./cmd/vgi-example-attach-options-worker
SIMPLE_WRITABLE_BINARY  := vgi-example-simple-writable-worker-go
SIMPLE_WRITABLE_CMD     := ./cmd/vgi-example-simple-writable-worker
WRITABLE_TX_BINARY      := vgi-example-writable-tx-worker-go
WRITABLE_TX_CMD         := ./cmd/vgi-example-writable-tx-worker

# Path to the DuckDB VGI extension checkout (contains the tests and the built
# unittest runner). Defaults to a sibling checkout; point it elsewhere with
#   make test VGI_DIR=/path/to/vgi
# VGI_EXT_DIR is the older name for the same setting and is still honored.
VGI_DIR      ?= $(or $(VGI_EXT_DIR),../vgi)

# Toggle between "release" and "debug" DuckDB builds.
# Override on the command line or via environment:
#   make test BUILD_TYPE=debug
BUILD_TYPE   ?= release

# Timeout per individual test (seconds).
TEST_TIMEOUT ?= 60

# Shared-memory side-channel segment size (bytes) for `make test-shm`.
# Setting VGI_RPC_SHM_SIZE_BYTES makes the DuckDB extension (the RPC client)
# create a POSIX shm segment and advertise it per request; the Go worker then
# attaches and uses zero-copy batch transfer. Default: 256 MiB.
SHM_SIZE_BYTES ?= 268435456

# Path to the DuckDB unittest runner for the selected build type.
UNITTEST     := $(VGI_DIR)/build/$(BUILD_TYPE)/test/unittest
DEBUG_BIN    := $(VGI_DIR)/build/debug/test/unittest

# The same runners, addressed from inside $(VGI_DIR). The sqllogictest
# runner resolves a test path against its own working directory, so the HTTP
# lane cds into the extension repo and names tests relative to it — exactly as
# the stdio `test` target does. Passing an out-of-tree path instead silently
# matches no test case and exits 0.
UNITTEST_REL := ./build/$(BUILD_TYPE)/test/unittest
DEBUG_BIN_REL := ./build/debug/test/unittest

# sqllogictest config passed to every unittest run (--test-config), relative
# to $(VGI_DIR), which every lane cds into. Without one, DuckDB's runner turns
# any error whose text contains "HTTP" or "Unable to connect" into a SKIP and
# exits 0 -- and over the HTTP transport every worker error contains "HTTP",
# so real failures were reported as skips. The extension ships this file
# (test/configs/no_error_skip.json); its one skip string matches no error. An
# empty "skip_error_messages" list is not an option: the runner crashes on it.
TEST_CONFIG  ?= test/configs/no_error_skip.json

# The HTTP lane's config for the tests outside test/sql/integration/:
# TEST_CONFIG (as its base_config) plus httpfs loaded into every database,
# which the HTTP transport requires and those tests do not `require`
# themselves. The integration tests do, and run with TEST_CONFIG alone, as in
# the extension's own HTTP runner: preloading httpfs there is not neutral
# (location_policy/external_access then aborts the runner at teardown, when
# httpfs touches the secret directory after external access was disabled).
HTTP_TEST_CONFIG ?= $(CURDIR)/ci/http-lane-test-config.json

# Absolute path to the worker binaries, passed to the test runner.
WORKER_PATH                  := $(CURDIR)/$(BINARY)
VERSIONED_WORKER_PATH        := $(CURDIR)/$(VERSIONED_BINARY)
VERSIONED_TABLES_WORKER_PATH := $(CURDIR)/$(VERSIONED_TABLES_BINARY)
ATTACH_OPTIONS_WORKER_PATH   := $(CURDIR)/$(ATTACH_OPTIONS_BINARY)
SIMPLE_WRITABLE_WORKER_PATH  := $(CURDIR)/$(SIMPLE_WRITABLE_BINARY)
WRITABLE_TX_WORKER_PATH      := $(CURDIR)/$(WRITABLE_TX_BINARY)

# Test directory inside the extension repo.
TEST_DIR     := $(VGI_DIR)/test/sql

# Discover all .test files and derive target names: test/sql/foo/bar.test → test/foo/bar
TEST_FILES       := $(shell find $(TEST_DIR) -name '*.test' 2>/dev/null)
TEST_TARGETS     := $(patsubst $(TEST_DIR)/%.test,test/%,$(TEST_FILES))
HTTP_TEST_TARGETS := $(patsubst $(TEST_DIR)/%.test,test-http/%,$(TEST_FILES))

# Tests expected to fail over HTTP.
#
# vgi_worker_pool asserts on the subprocess worker pool: vgi_worker_pool() rows
# and PID reuse across connections. An http:// LOCATION never populates that
# pool (the first assertion that fails is `COUNT(*) >= 1 FROM
# vgi_worker_pool()`), so the test needs a subprocess transport the HTTP lane
# structurally cannot provide. The reference runner
# ($(VGI_DIR)/test/run_http_integration.sh) only covers test/sql/integration/*,
# so it never runs it; the launcher lane excludes it for the same reason.
HTTP_XFAIL_TESTS := vgi_worker_pool

# The HTTP worker is started with its working directory set to $(VGI_DIR),
# the same directory the unittest runner runs from. COPY ... TO writes the file
# itself, and the test scripts name it with a path relative to that directory
# (duckdb_unittest_tempdir/...). Over stdio the worker inherits DuckDB's cwd for
# free; over HTTP it is an independent process, so the cwd has to be set here.

.PHONY: build clean fmt vet lint test test-unit test-single test-shm test-http test-all new-worker

# COVER=1 builds coverage-instrumented worker binaries (`go build -cover`).
# The integration suite runs the workers as separate processes, so `go test`
# can't measure them — instead the instrumented binaries write coverage pods to
# $GOCOVERDIR on clean exit (which the workers do: graceful SIGTERM shutdown /
# stdin EOF / idle timeout). -coverpkg covers the whole module, so the report
# reflects how much of the vgi/ SDK real protocol traffic exercises, not just
# the example functions. See ci/run-integration.sh (COVERAGE=1).
GO_BUILD_FLAGS :=
ifeq ($(COVER),1)
# -covermode=atomic (not the -cover default of `set`) so the worker can snapshot
# live counters mid-run via runtime/coverage.WriteCountersDir — the harness kills
# the long-lived HTTP worker before a clean exit (see cmd/.../coverage.go).
GO_BUILD_FLAGS := -cover -covermode=atomic -coverpkg=./...
endif

# Compile the example worker binaries.
build:
	go build $(GO_BUILD_FLAGS) -o $(BINARY) $(CMD)
	go build $(GO_BUILD_FLAGS) -o $(VERSIONED_BINARY) $(VERSIONED_CMD)
	go build $(GO_BUILD_FLAGS) -o $(VERSIONED_TABLES_BINARY) $(VERSIONED_TABLES_CMD)
	go build $(GO_BUILD_FLAGS) -o $(ATTACH_OPTIONS_BINARY) $(ATTACH_OPTIONS_CMD)
	go build $(GO_BUILD_FLAGS) -o $(SIMPLE_WRITABLE_BINARY) $(SIMPLE_WRITABLE_CMD)
	go build $(GO_BUILD_FLAGS) -o $(WRITABLE_TX_BINARY) $(WRITABLE_TX_CMD)

# Remove built binaries.
clean:
	rm -f $(BINARY) $(VERSIONED_BINARY) $(VERSIONED_TABLES_BINARY) $(ATTACH_OPTIONS_BINARY) $(SIMPLE_WRITABLE_BINARY) $(WRITABLE_TX_BINARY)

# Format all Go source files.
fmt:
	go fmt ./...

# Run go vet across all packages.
vet:
	go vet ./...

# Run golangci-lint (config: .golangci.yml).
lint:
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found. Install: https://golangci-lint.run/usage/install/"; \
		exit 1; \
	}
	golangci-lint run ./...

# Pure-Go unit tests with coverage. Writes coverage.out and prints a summary.
test-unit:
	go test -race -coverprofile=coverage.out -covermode=atomic ./...
	@go tool cover -func=coverage.out | tail -1

# Landing-surface conformance: boot the example HTTP worker and run the
# cross-language landing checker (schema validation + asset marker + column
# endpoints) against it. Requires Python with the `jsonschema` package.
# Retired: new workers start from the vgi-starter-go template, which has tests, CI,
# Docker and releases. Kept so the old command points somewhere useful.
new-worker:
	@echo "make new-worker is retired. Start from the template instead:"
	@echo "  gh repo create my-worker --template Query-farm/vgi-starter-go --private --clone"
	@echo "  cd my-worker && make init NAME=my_worker && make check"
	@echo "See https://github.com/Query-farm/vgi-starter-go"
	@exit 2

# Run the full integration test suite.
# Rebuilds the workers first to ensure tests use the latest code.
# Versioned-worker env vars make require-env-gated tests in
# test/sql/integration/attach/versioning*.test and versioned_tables*.test
# run against the Go workers too. The ~writable glob excludes the
# writable-catalog tests (opt-in via VGI_WORKER_ENABLE_WRITABLE).
#
# VGI_SYNC_INIT_GLOBAL=1 forces the C++ extension's init_global RPC to run
# synchronously rather than on a background future. Without this, the
# extension reports max_processes=1 to DuckDB at pipeline-schedule time
# (the actual max_workers comes back from the worker after EnsureInitApplied,
# but by then the scheduler has already committed to a single-thread plan),
# so multi-conn parallel-init tests (partitioned_sequence,
# filter_echo_partitioned, order_preservation_modes, vgi_integration) only
# observe a single connection. Default async mode is fine for production
# (async hides RPC latency); the tests assert what max_workers _should_
# yield, so we run the suite with sync init to exercise that path.
# Coverage gates — see the note in vgi/Makefile (VGI_EXPECTED_SKIPS). A lane
# that stops running tests reports GREEN: it has fewer results, and every one
# of them passes. That is how a fixture worker silently dropping out of the
# environment goes unnoticed, so a bare `unittest` invocation (which this
# target used until now) cannot tell "everything passed" from "nothing ran".
#
#   --min-executed   a floor on tests that actually ran. Set just under the
#                    lane's current count; if a drop is intentional, lower it
#                    in the same commit that causes it.
#   --allow-skip     the skip reasons this lane expects. An UNLISTED reason
#                    fails the run, so a newly-gated test cannot quietly leave
#                    the lane.
#
# Go runs 329 today (2026-10-06; +5 when the catalog_contents fixtures landed;
# -2 on 2026-11-08 when the two crash-recovery files moved to vgi test_deferred/).
GO_MIN_EXECUTED ?= 303

# Engine-gated native tests (VGI_DIR/CLAUDE.md, "Gate only the cases that need
# the feature"). The native Makefile decides which engine features the built
# DuckDB has (VGI_ENGINE_TEST_VARS: on Haybarn each is 1, on upstream unset) and
# the skip reasons that gating produces (VGI_ENGINE_EXPECTED_SKIPS). Take both
# from VGI_DIR instead of restating them, so a new engine gate needs no change
# here. The skip list is read with `--eval` (GNU make >= 4); an older make falls
# back to `require-env-not VAR` for each variable engine_test_env reports set,
# which is exactly the Haybarn list. `make print-engine-skips` shows both.
VGI_ENGINE_TEST_ENV := $(shell $(MAKE) -s --no-print-directory -C $(VGI_DIR) engine_test_env 2>/dev/null)
VGI_ENGINE_EXPECTED_SKIPS := $(strip $(shell $(MAKE) -s --no-print-directory -C $(VGI_DIR) \
	--eval 'vgi_go_print_engine_skips: ; $$(info $$(VGI_ENGINE_EXPECTED_SKIPS))@:' vgi_go_print_engine_skips 2>/dev/null))
ifeq ($(VGI_ENGINE_EXPECTED_SKIPS),)
VGI_ENGINE_EXPECTED_SKIPS := $(foreach kv,$(VGI_ENGINE_TEST_ENV),--allow-skip 'require-env-not $(firstword $(subst =, ,$(kv)))')
endif
# Loads engine_test_env's variables into a recipe's shell (run from VGI_DIR).
LOAD_ENGINE_TEST_ENV = set -a; eval "$$($(MAKE) -s --no-print-directory engine_test_env 2>/dev/null)"; set +a

COVERAGE_GATE := --min-executed $(GO_MIN_EXECUTED) \
	--allow-skip 'require spatial' \
	--allow-skip 'require-env VGI_DOCKER_IMAGE' \
	--allow-skip 'require-env VGI_DOCKER_TCP_IMAGE' \
	--allow-skip 'require-env VGI_DOCKER_TX_IMAGE' \
	--allow-skip 'require-env VGI_VISIBILITY_WORKER' \
	--allow-skip 'require-env VGI_WRITE_CONTRACT_WORKER' \
	--allow-skip 'require-env VGI_GITHUB_NETWORK_TESTS' \
	--allow-skip 'require-env VGI_TEST_ICEBERG' \
	--allow-skip 'require-env VGI_TEST_COMPANION_TARGET' \
	--allow-skip 'require-env VGI_TEST_BEARER_TOKEN' \
	--allow-skip 'require-env VGI_TEST_BRANCH_DIR' \
	--allow-skip 'require-env VGI_HTTP_TRANSPORT' \
	--allow-skip 'require-env VGI_HTTP_DISABLE_ZSTD' \
	--allow-skip 'require-env VGI_HTTP_NO_COMPRESSION' \
	--allow-skip 'require-env VGI_VERSIONED_HTTP_WORKER' \
	--allow-skip 'require-env VGI_VERSIONED_TABLES_HTTP_WORKER' \
	--allow-skip 'require-env VGI_WORKER_SUPPORTS_DYNAMIC_CODE' \
	--allow-skip 'require-env VGI_SIMPLE_WRITABLE_WORKER' \
	--allow-skip 'require-env VGI_SCHEMA_RECONCILE_DB' \
	--allow-skip 'require-env VGI_RULES_WORKER' \
	--allow-skip 'require-env VGI_REQUIRE_LAUNCHER_TRANSPORT' \
	--allow-skip 'require-env VGI_ATTACH_OPTIONS_REQUIRED_WORKER' \
	--allow-skip 'require-env VGI_BAD_ENUM_WORKER' \
	--allow-skip 'require-env VGI_BAD_PROTOCOL_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_BUN_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_PYTHON_WORKER' \
	--allow-skip 'require-env VGI_DATABASE_RUST_WORKER' \
	--allow-skip 'require-env VGI_MALFORMED_BATCH_WORKER' \
	--allow-skip 'require-env VGI_FAULT_WORKER' \
	--allow-skip 'require-env VGI_REGRESSION_WORKER' \
	--allow-skip 'require-env VGI_WRITABLE_STATS_WORKER' \
	--allow-skip 'require-env VGI_AGG_LIFETIME_WORKER' \
	--allow-skip 'require-env VGI_BLOB_VENDOR_URL' \
	--allow-skip 'require-env VGI_EXTERNAL_PROBE_WORKER' \
	--allow-skip 'require-env VGI_PROTOCOL_RANGE_WORKER' \
	--allow-skip 'require-env VGI_WORKER_ARGUMENTS_REF' \
	--allow-skip 'require-env VGI_WORKER_INIT_STATE_REF' \
	--allow-skip 'require-env VGI_ROWID_CONSTRAINT_WORKER' \
	$(VGI_ENGINE_EXPECTED_SKIPS)

# Show the engine-gated skip reasons and variables taken from VGI_DIR.
.PHONY: print-engine-skips
print-engine-skips:
	@$(info engine env: $(VGI_ENGINE_TEST_ENV))$(info engine skips: $(VGI_ENGINE_EXPECTED_SKIPS)):

test: build
	cd $(VGI_DIR) && $(LOAD_ENGINE_TEST_ENV) && \
	    VGI_SYNC_INIT_GLOBAL=1 \
	    VGI_SECRET_LOOKUP_FIXTURES=1 \
	    VGI_TEST_WORKER=$(WORKER_PATH) \
	    VGI_VERSIONED_WORKER=$(VERSIONED_WORKER_PATH) \
	    VGI_VERSIONED_TABLES_WORKER=$(VERSIONED_TABLES_WORKER_PATH) \
	    VGI_ATTACH_OPTIONS_WORKER=$(ATTACH_OPTIONS_WORKER_PATH) \
	    VGI_SIMPLE_WRITABLE_WORKER=$(SIMPLE_WRITABLE_WORKER_PATH) \
	    VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER=$(WRITABLE_TX_WORKER_PATH) \
	    python3 scripts/run_tests.py -j 6 --test-config $(TEST_CONFIG) $(COVERAGE_GATE) \
	        "test/*" "~test/sql/duckdb2/default_schema.test" "~test/sql/duckdb2/column_paths.test" "~test/sql/duckdb2/required_filter_paths.test" "~test/sql/duckdb2/view_alias_metadata.test" "~test/sql/duckdb2/schema_dependencies.test" "~test/sql/integration/writable/*"

# Run a single integration test file.
# Example:
#   make test-single TEST=test/sql/integration/scalar/add_values.test
test-single: build
	cd $(VGI_DIR) && $(LOAD_ENGINE_TEST_ENV) && \
	    VGI_SYNC_INIT_GLOBAL=1 \
	    VGI_SECRET_LOOKUP_FIXTURES=1 \
	    VGI_TEST_WORKER=$(WORKER_PATH) \
	    VGI_VERSIONED_WORKER=$(VERSIONED_WORKER_PATH) \
	    VGI_VERSIONED_TABLES_WORKER=$(VERSIONED_TABLES_WORKER_PATH) \
	    VGI_ATTACH_OPTIONS_WORKER=$(ATTACH_OPTIONS_WORKER_PATH) \
	    VGI_SIMPLE_WRITABLE_WORKER=$(SIMPLE_WRITABLE_WORKER_PATH) \
	    VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER=$(WRITABLE_TX_WORKER_PATH) \
	    $(UNITTEST_REL) --test-config $(TEST_CONFIG) "$(TEST)"

# Run the full integration test suite with the shared-memory side-channel
# enabled. Identical to `make test` plus VGI_RPC_SHM_SIZE_BYTES, which makes
# the extension (RPC client) create a POSIX shm segment and advertise it; the
# Go worker attaches and uses zero-copy batch transfer over stdio. SHM is
# transparent to test outcomes, so the same .test files exercise the SHM path.
# Set VGI_RPC_SHM_DEBUG=1 in your environment to trace resolved/fallback batches.
#   make test-shm                         # 256 MiB segment (default)
#   make test-shm SHM_SIZE_BYTES=67108864 # 64 MiB segment
test-shm: build
	cd $(VGI_DIR) && $(LOAD_ENGINE_TEST_ENV) && \
	    VGI_SYNC_INIT_GLOBAL=1 \
	    VGI_SECRET_LOOKUP_FIXTURES=1 \
	    VGI_RPC_SHM_SIZE_BYTES=$(SHM_SIZE_BYTES) \
	    VGI_TEST_WORKER=$(WORKER_PATH) \
	    VGI_VERSIONED_WORKER=$(VERSIONED_WORKER_PATH) \
	    VGI_VERSIONED_TABLES_WORKER=$(VERSIONED_TABLES_WORKER_PATH) \
	    VGI_ATTACH_OPTIONS_WORKER=$(ATTACH_OPTIONS_WORKER_PATH) \
	    VGI_SIMPLE_WRITABLE_WORKER=$(SIMPLE_WRITABLE_WORKER_PATH) \
	    VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER=$(WRITABLE_TX_WORKER_PATH) \
	    $(UNITTEST_REL) --test-config $(TEST_CONFIG) "test/*" "~test/sql/duckdb2/default_schema.test" "~test/sql/duckdb2/column_paths.test" "~test/sql/duckdb2/required_filter_paths.test" "~test/sql/duckdb2/view_alias_metadata.test" "~test/sql/duckdb2/schema_dependencies.test" "~test/sql/integration/writable/*"

# Run the full integration test suite over HTTP transport.
# Each test starts a fresh HTTP worker, discovers the port, runs the test,
# and cleans up. Tests in HTTP_XFAIL_TESTS are expected to fail.
test-http: build $(HTTP_TEST_TARGETS)

# Run the full integration suite over the launcher (AF_UNIX 'launch:')
# transport. EVERY worker is wrapped in a launch: LOCATION so the extension
# spawns it through the launcher with --unix/--idle-timeout appended (a worker
# left unprefixed would silently run over stdio here);
# VGI_REQUIRE_LAUNCHER_TRANSPORT additionally un-skips the launcher-only test
# group. Mirrors the vgi Makefile's test_launcher — the point is that the
# launcher path yields identical query results to the subprocess path, which
# only a full-suite run demonstrates.
#
# vgi_worker_pool.test is excluded: it asserts subprocess-pool PID reuse, which
# the AF_UNIX launcher transport structurally cannot satisfy (the C++ launcher
# owns the process, not the subprocess pool). It is an HTTP_XFAIL for the same
# reason, and ci/run-integration.sh's launch lane never stages it either (its
# SUITE_GLOB is test/sql/integration/* only). Excluding it here keeps `make
# test-launcher` matching what CI actually runs.
test-launcher: build
	cd $(VGI_DIR) && $(LOAD_ENGINE_TEST_ENV) && \
	    VGI_SYNC_INIT_GLOBAL=1 \
	    VGI_SECRET_LOOKUP_FIXTURES=1 \
	    VGI_REQUIRE_LAUNCHER_TRANSPORT=1 \
	    VGI_TEST_WORKER="launch:$(WORKER_PATH)" \
	    VGI_VERSIONED_WORKER="launch:$(VERSIONED_WORKER_PATH)" \
	    VGI_VERSIONED_TABLES_WORKER="launch:$(VERSIONED_TABLES_WORKER_PATH)" \
	    VGI_ATTACH_OPTIONS_WORKER="launch:$(ATTACH_OPTIONS_WORKER_PATH)" \
	    VGI_SIMPLE_WRITABLE_WORKER="launch:$(SIMPLE_WRITABLE_WORKER_PATH)" \
	    VGI_WRITABLE_TX_FIXTURES=1 VGI_WRITABLE_TX_WORKER="launch:$(WRITABLE_TX_WORKER_PATH)" \
	    $(UNITTEST_REL) --test-config $(TEST_CONFIG) "test/*" "~test/sql/duckdb2/default_schema.test" "~test/sql/duckdb2/column_paths.test" "~test/sql/duckdb2/required_filter_paths.test" "~test/sql/duckdb2/view_alias_metadata.test" "~test/sql/duckdb2/schema_dependencies.test" "~test/sql/integration/writable/*" "~test/sql/vgi_worker_pool.test"

# Run stdio, stdio+shm, HTTP, and launcher tests.
test-all: test test-shm test-http test-launcher

# Pattern rule: HTTP transport — starts server per test, discovers port, cleans up.
# database_worker/package.test packages an executable worker, and an HTTP URL
# cannot be packaged, so VGI_DATABASE_PACKAGE_WORKER hands it the subprocess
# binary -- as ci/run-integration.sh and the extension's own HTTP runner do.
test-http/%: build
	@test_file="$(TEST_DIR)/$*.test"; \
	if [ ! -f "$$test_file" ]; then \
		echo "ERROR: test file not found: $$test_file"; \
		exit 1; \
	fi; \
	port_fifo=$$(mktemp -u); \
	mkfifo "$$port_fifo"; \
	(cd $(VGI_DIR) && exec $(WORKER_PATH) --http) > "$$port_fifo" 2>/dev/null & \
	http_pid=$$!; \
	cleanup() { kill $$http_pid 2>/dev/null; wait $$http_pid 2>/dev/null; rm -f "$$port_fifo"; }; \
	trap cleanup EXIT; \
	port_line=""; \
	read -t 10 port_line < "$$port_fifo" || { \
		echo "ERROR: HTTP worker did not print PORT line within 10s"; \
		kill $$http_pid 2>/dev/null; rm -f "$$port_fifo"; \
		exit 1; \
	}; \
	rm -f "$$port_fifo"; \
	port=$${port_line#PORT:}; \
	export VGI_TEST_WORKER="http://127.0.0.1:$$port"; \
	export VGI_DATABASE_PACKAGE_WORKER="$(WORKER_PATH)"; \
	is_xfail=false; \
	for xf in $(HTTP_XFAIL_TESTS); do \
		if [ "$$xf" = "$*" ]; then is_xfail=true; break; fi; \
	done; \
	case "$*" in integration/*) test_config="$(TEST_CONFIG)" ;; *) test_config="$(HTTP_TEST_CONFIG)" ;; esac; \
	out=$$(cd $(VGI_DIR) && timeout $(TEST_TIMEOUT) $(UNITTEST_REL) --test-config "$$test_config" "test/sql/$*.test" 2>&1); \
	rc=$$?; \
	if [ $$rc -eq 0 ] && printf '%s' "$$out" | grep -q "All tests were skipped"; then \
		echo "SKIP  $* [http]"; \
		printf '%s\n' "$$out" | grep -A2 "Skipped tests for the following reasons" | tail -n +2; \
	elif [ $$rc -eq 0 ]; then \
		if $$is_xfail; then \
			echo "XPASS $* [http] (expected failure now passes — remove from HTTP_XFAIL_TESTS)"; \
		else \
			echo "PASS  $* [http]"; \
		fi; \
	else \
		if $$is_xfail; then \
			echo "XFAIL $* [http] (expected failure)"; \
		else \
			echo "FAIL  $* [http] (release, rc=$$rc) — rerunning with debug binary..."; \
			printf '%s\n' "$$out" | tail -40; \
			(cd $(VGI_DIR) && timeout $(TEST_TIMEOUT) $(DEBUG_BIN_REL) --test-config "$$test_config" -s "test/sql/$*.test" 2>&1) || true; \
			kill $$http_pid 2>/dev/null; wait $$http_pid 2>/dev/null; \
			exit 1; \
		fi; \
	fi; \
	kill $$http_pid 2>/dev/null; wait $$http_pid 2>/dev/null; true
