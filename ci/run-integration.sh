#!/usr/bin/env bash
# Copyright 2025, 2026 Query Farm LLC - https://query.farm
#
# Run the canonical Query-farm/vgi integration sqllogictest suite against the Go
# example worker. CI uses the matching native runner; local standalone runs
# default to the signed community extension. See ci/README.md.
#
# Ported from vgi-java's harness. Two simplifications for the Go port:
#   * vgi-go builds FIVE dedicated worker binaries (one per catalog), so there
#     are no catalog "wrapper" scripts — the binaries are used directly.
#   * the RPC layer is the published github.com/Query-farm/vgi-rpc-go module, so
#     nothing is built from source beyond the worker itself.
#
# The lanes mirror the env wiring of the vgi repo's Makefile `test_subprocess` /
# `test_launcher` / `test_http` targets, with one deliberate divergence: the
# `shm` lane layers the shared-memory side channel on the LAUNCHER rather than
# on raw subprocess, to avoid re-paying the fork-per-connection cost the stdio
# lane already covers. See the shm|launch case below.
#
# Required environment:
#   VGI_SRC           path to a Query-farm/vgi checkout (contains test/sql/integration)
#   HAYBARN_UNITTEST  path to the haybarn-unittest binary
# Optional:
#   BIN_DIR           dir holding the built worker binaries (default: repo root)
#   TRANSPORT         stdio | shm | launch | http | vendor | s3   (default: stdio)
#                     vendor = the http lane with the blob vendor: see below
#                     s3     = the http lane with direct S3 storage (RustFS)
#   VGI_RPC_SHM_SIZE_BYTES  shm side-channel segment size (the shm lane)
#   RUNNER_LINKS_EXTENSIONS  1 uses the native runner's linked extensions and disables installs
#   STAGE             scratch dir for the preprocessed test tree (default: mktemp)
set -euo pipefail

: "${VGI_SRC:?path to a Query-farm/vgi checkout}"
: "${HAYBARN_UNITTEST:?path to the haybarn-unittest binary}"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
BIN_DIR="${BIN_DIR:-$REPO}"
STAGE="${STAGE:-$(mktemp -d)}"
TRANSPORT="${TRANSPORT:-stdio}"
PREPROCESS=1
if [ "${RUNNER_LINKS_EXTENSIONS:-0}" = "1" ]; then
  PREPROCESS=0
fi
INTEGRATION="$VGI_SRC/test/sql/integration"
[ -d "$INTEGRATION" ] || { echo "::error::no test/sql/integration under VGI_SRC=$VGI_SRC"; exit 1; }

# sqllogictest config for every suite run. Without --test-config, DuckDB's
# runner turns any error whose text contains "HTTP" or "Unable to connect" into
# a SKIP and exits 0 -- over the HTTP transport, every worker error -- so the
# http lane reported real failures as skips. The file comes from the same vgi
# checkout the suite does (test/configs/no_error_skip.json); its one skip string
# matches no error. (An empty skip list is not an option: the runner crashes.)
TEST_CONFIG="$VGI_SRC/test/configs/no_error_skip.json"
[ -f "$TEST_CONFIG" ] || { echo "::error::pinned VGI suite is missing $TEST_CONFIG"; exit 1; }

# The dedicated worker binaries (make build).
WORKER="$BIN_DIR/vgi-example-worker-go"
VERSIONED="$BIN_DIR/vgi-example-versioned-worker-go"
VERSIONED_TABLES="$BIN_DIR/vgi-example-versioned-tables-worker-go"
ATTACH_OPTIONS="$BIN_DIR/vgi-example-attach-options-worker-go"
SIMPLE_WRITABLE="$BIN_DIR/vgi-example-simple-writable-worker-go"
WRITABLE_TX="$BIN_DIR/vgi-example-writable-tx-worker-go"
for b in "$WORKER" "$VERSIONED" "$VERSIONED_TABLES" "$ATTACH_OPTIONS" "$SIMPLE_WRITABLE" "$WRITABLE_TX"; do
  [ -x "$b" ] || { echo "::error::missing worker binary $b (run: make build)"; exit 1; }
done

# ---------------------------------------------------------------------------
# Stage a copy of the suite. The standalone release runner needs each
# `require <ext>` gate rewritten into signed INSTALL+LOAD; the matching native
# runner keeps those gates and uses its linked extensions. On the HTTP lane
# both modes ensure httpfs is available before each worker ATTACH.
# ---------------------------------------------------------------------------
AWK_HTTP=0
EXTRA_SKIP=()
# Nothing is dropped on the launcher lanes. The vgi Makefile's test_launcher
# excludes two files, and neither applies here:
#   * test/sql/vgi_worker_pool.test — outside test/sql/integration, so the find
#     below never stages it.
#   * table/filter_echo_partitioned.test — excluded upstream for asserting >1
#     distinct worker_pid, which AF_UNIX socket pooling can't satisfy. That
#     rationale is stale: the test now counts transport-neutral `conn=` ids (see
#     its own comment), and it passes over launch: against the Go fixture worker
#     (verified: 36 assertions). Keeping it preserves coverage of exactly what
#     the launcher changes — connection multiplexing.
if [ "$TRANSPORT" = "http" ] || [ "$TRANSPORT" = "vendor" ] || [ "$TRANSPORT" = "s3" ]; then
  AWK_HTTP=1
  # Dropped on http only:
  #   * projection_pushdown_repro.test — one POST round-trip per two rows; fully
  #     covered by the stdio lane.
  EXTRA_SKIP=(
    -not -name 'projection_pushdown_repro.test'
  )
fi

echo "Staging preprocessed tests into $STAGE (transport=$TRANSPORT) ..."
mkdir -p "$STAGE/test/sql/integration"
( cd "$INTEGRATION"
  # Out of scope:
  #   writable/ — opt-in generic writable catalog (VGI_WORKER_ENABLE_WRITABLE),
  #     not modelled by a cross-language fixture.
  #   nested_type_combinations.test — segfaults the prebuilt standalone runner
  #     (a property of that C++ build, not the worker — the worker passes it
  #     against a locally-built unittest).
  # simple_writable/ IS staged: VGI_SIMPLE_WRITABLE_WORKER (below) points at the
  # Go fixture worker, so the 5 cross-language write tests run on every lane —
  # that var is always a spawned binary, so they run over subprocess (or the
  # launcher) even on the http lane.
  find . -name '*.test' \
       -not -path './writable/*' \
       -not -name 'nested_type_combinations.test' \
       ${EXTRA_SKIP[@]+"${EXTRA_SKIP[@]}"} | while read -r f; do
    mkdir -p "$STAGE/test/sql/integration/$(dirname "$f")"
    awk -v http="$AWK_HTTP" -v install="$PREPROCESS" -f "$HERE/preprocess-require.awk" "$f" > "$STAGE/test/sql/integration/$f"
  done )

# The vendor lane also runs test/sql/external_storage/ (blob-vendor
# externalization, the extension's docs/testing/blob-test-catalog.md contract),
# staged the same way.
if [ "$TRANSPORT" = "vendor" ]; then
  EXTERNAL_STORAGE="$VGI_SRC/test/sql/external_storage"
  [ -d "$EXTERNAL_STORAGE" ] || { echo "::error::no test/sql/external_storage under VGI_SRC=$VGI_SRC"; exit 1; }
  mkdir -p "$STAGE/test/sql/external_storage" "$STAGE/test/sql/external_storage_server_env"
  for f in "$EXTERNAL_STORAGE"/*.test; do
    # A file declaring `# server-env: NAME=VALUE` needs its own worker started
    # with that environment (vgi scripts/run_tests.py --server-per-test), so it
    # is staged apart and run against one below.
    dest="$STAGE/test/sql/external_storage"
    if head -40 "$f" | grep -qE '^#[[:space:]]*server-env:'; then
      dest="$STAGE/test/sql/external_storage_server_env"
    fi
    awk -v http="$AWK_HTTP" -v install="$PREPROCESS" -f "$HERE/preprocess-require.awk" "$f" \
      > "$dest/$(basename "$f")"
  done
fi

# The database-worker tests package this executable through a path relative to
# the staged unittest working directory. Staging only .test files leaves that
# path unmatched, so preserve the fixture and its executable bit explicitly.
DATABASE_WORKER_FIXTURE="$VGI_SRC/test/support/database_worker_fixture.sh"
if [ ! -f "$DATABASE_WORKER_FIXTURE" ]; then
  echo "::error::pinned VGI suite is missing $DATABASE_WORKER_FIXTURE" >&2
  exit 1
fi
mkdir -p "$STAGE/test/support"
install -m 0755 "$DATABASE_WORKER_FIXTURE" \
  "$STAGE/test/support/database_worker_fixture.sh"

# Empty VGI_RPC_SHM_SIZE_BYTES must not reach the C++ client (it would try to
# attach a zero-size segment); only a real value enables the shm side channel.
[ -n "${VGI_RPC_SHM_SIZE_BYTES:-}" ] || unset VGI_RPC_SHM_SIZE_BYTES

# Force the C++ extension's init_global RPC to run synchronously so multi-conn
# parallel-init tests observe the worker's real max_workers (mirrors the Makefile).
export VGI_SYNC_INIT_GLOBAL=1

# The example worker implements the five secret-lookup conformance fixtures
# (examples/table/secret_lookup.go; vgi docs/secret_lookup_fixtures.md), so opt
# in to test/sql/integration/secret/secret_lookup_*.test on every lane.
export VGI_SECRET_LOOKUP_FIXTURES=1

# Branch fixtures (catalog/multi_branch_*, catalog/scan_planning_*,
# table/required_filters_native): each test writes its parquet/csv under
# ${VGI_TEST_BRANCH_DIR} and the example worker returns branches naming the
# same paths (branchPath in cmd/vgi-example-worker), so both must see one dir.
# Exported before any worker boots; the http workers inherit it.
export VGI_TEST_BRANCH_DIR="${VGI_TEST_BRANCH_DIR:-$(mktemp -d)}"

# Coverage: when COVERAGE=1 the workers were built with `make build COVER=1`
# (go build -cover -covermode=atomic). Exporting GOCOVERDIR makes every worker
# process this run spawns — the main worker, the versioned HTTP workers, and the
# per-scan multi-worker connections — write its coverage pods there. Subprocess
# workers flush on their clean exit (stdin EOF); the long-lived HTTP worker is
# torn down abruptly by the harness, so it snapshots counters on an interval
# instead (see internal/covflush — hence -covermode=atomic). Launcher workers
# outlive the run (idle timeout), so they rely on that same interval snapshot.
# Pods are uniquely named, so many workers share one dir; `go tool covdata`
# merges them. A report is emitted after the suite (see end of file).
if [ "${COVERAGE:-0}" = "1" ]; then
  GOCOVERDIR="${GOCOVERDIR:-$(mktemp -d)}"
  mkdir -p "$GOCOVERDIR"
  export GOCOVERDIR
  echo "Coverage on — pods -> $GOCOVERDIR"
fi

# Background workers (http servers) are tracked in a file and SIGTERMed on exit.
# A file (not a shell array) keeps the teardown robust regardless of how
# boot_http_worker is invoked, and SIGTERM (not SIGKILL) lets each worker shut
# down gracefully — which writes a final coverage pod on a COVER=1 build.
# Each line is "<pid>\t<critical>\t<binary>\t<logfile>" (see boot_http_worker).
BG_PIDS_FILE="$(mktemp)"
cleanup() {
  # The s3 lane's RustFS container (ci/start-rustfs.sh).
  if declare -F stop_rustfs >/dev/null; then stop_rustfs; fi
  [ -f "$BG_PIDS_FILE" ] || return 0
  while IFS="$(printf '\t')" read -r p _ _ _; do
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done < "$BG_PIDS_FILE"
}
trap cleanup EXIT

# assert_bg_workers_alive — check the background http workers survived the run
# just finished, dumping the log of any that did not.
#
# A dead worker is otherwise near-invisible: every later ATTACH against it fails
# and the runner's default error handling turns that cascade into *skips*, so
# the lane still prints "All tests passed" having tested nothing past the point
# of death. That is how the http lane came to skip 175 of its 287 files while
# reporting green (run 30025057387) — the crash tests SIGKILLed the one shared
# worker at file 133.
#
# Only a CRITICAL worker (the http lane's VGI_TEST_WORKER, which the whole suite
# attaches) fails the lane. The stdio lane's secondary versioned/versioned-tables
# http workers are best-effort: they serve five files in the middle of the run,
# and an exit after those has no bearing on the result, so they only warn.
assert_bg_workers_alive() {
  local rc=0 p critical exe log
  [ -s "$BG_PIDS_FILE" ] || return 0
  while IFS="$(printf '\t')" read -r p critical exe log; do
    [ -n "$p" ] || continue
    kill -0 "$p" 2>/dev/null && continue
    if [ "$critical" = "1" ]; then
      echo "::error::the shared http worker '$exe' (pid $p) died during the run —" \
           "everything attached to it after that point was not really tested." \
           "Its log follows."
      rc=1
    else
      echo "::warning::background http worker '$exe' (pid $p) exited during the run." \
           "It only backs the versioned_*_http tests; its log follows."
    fi
    [ -n "$log" ] && [ -f "$log" ] && sed -n '1,200p' "$log"
  done < "$BG_PIDS_FILE"
  return "$rc"
}

# boot_http_worker <binary> <critical> — start it as an HTTP server on an
# ephemeral port and set BOOTED_PORT to the port it reports (PORT:<n>, the
# worker's readiness contract). <critical>=1 means the whole suite attaches it,
# so assert_bg_workers_alive fails the lane if it dies (see there). Sets a global rather than echoing because the caller must NOT wrap
# it in $(...): a command-substitution subshell reparents the backgrounded worker
# out of the main shell, so it can't be `wait`ed on and dies abnormally on script
# teardown — which skips the coverage-pod flush of a `-cover` build.
BOOTED_PORT=""
boot_http_worker() {
  local exe="$1" critical="${2:-0}" log pid port=""
  BOOTED_PORT=""
  log="$(mktemp)"
  # Start the worker in its OWN session/process group. The standalone runner's
  # worker-pool teardown signals its whole process group on exit; an HTTP worker
  # sharing that group would be killed there (uncleanly, before its -cover pods
  # flush). A new session lets it survive until we SIGTERM it ourselves below,
  # where graceful shutdown flushes coverage. setsid execs in place (so $! is the
  # worker); perl is the macOS fallback (no setsid); plain exec is last resort.
  # Start the worker with its cwd set to $STAGE — the same directory the unittest
  # runs from, so DuckDB's per-test temp dir (__TEST_DIR__ → duckdb_unittest_tempdir/
  # <pid>) and the worker resolve the SAME relative path. Without this the http
  # worker (a separate process started from the repo root) cannot create the
  # COPY ... TO destination the test hands it as a relative path.
  if command -v setsid >/dev/null 2>&1; then
    ( cd "$STAGE" && exec setsid "$exe" --http ) >"$log" 2>&1 &
  elif command -v perl >/dev/null 2>&1; then
    ( cd "$STAGE" && exec perl -e 'use POSIX qw(setsid); setsid(); exec @ARGV' "$exe" --http ) >"$log" 2>&1 &
  else
    ( cd "$STAGE" && exec "$exe" --http ) >"$log" 2>&1 &
  fi
  pid=$!
  printf '%s\t%s\t%s\t%s\n' "$pid" "$critical" "$(basename "$exe")" "$log" >> "$BG_PIDS_FILE"
  for _ in $(seq 1 60); do
    kill -0 "$pid" 2>/dev/null || { echo "::error::http worker '$exe' exited" >&2; cat "$log" >&2; return 1; }
    port="$(sed -n 's/.*PORT:\([0-9]*\).*/\1/p' "$log" | head -1)"
    [ -n "$port" ] && break
    sleep 0.5
  done
  [ -n "$port" ] || { echo "::error::http worker '$exe' never reported a port" >&2; cat "$log" >&2; return 1; }
  BOOTED_PORT="$port"
}

# On the launcher-family lanes EVERY worker is fronted by `launch:` so the C++
# launcher serves it (ResolveLauncherSocketPath -> AF_UNIX -> UnixSocketWorker),
# as the vgi Makefile's test_launcher does. A worker left unprefixed would
# silently run over stdio inside a launcher lane. Empty on stdio and http.
LAUNCH_PREFIX=""
case "$TRANSPORT" in shm|launch) LAUNCH_PREFIX="launch:" ;; esac

# The simple_writable fixture worker un-skips the cross-language
# simple_writable/*.test write-path tests. Set on every lane — on the http lane
# it stays a plain binary path, so those tests run over subprocess there rather
# than skipping.
export VGI_SIMPLE_WRITABLE_WORKER="${LAUNCH_PREFIX}${SIMPLE_WRITABLE}"
# The txfix fixture worker un-skips writable_tx/*.test (writable descriptor
# tables, per-ATTACH transactions, transaction hooks, secret ATTACH options).
# Its LOCATION follows the lane: a plain path on stdio, launch: on the launcher
# lanes, and its own http:// server on the http lane (set below), so the
# sealed transaction-id path is exercised over HTTP. Its state file lives in a
# per-run directory shared by all of its worker processes.
export VGI_WRITABLE_TX_FIXTURES=1
export VGI_WRITABLE_TX_WORKER="${LAUNCH_PREFIX}${WRITABLE_TX}"
VGI_TXFIX_STATE_DIR="$(mktemp -d)"
export VGI_TXFIX_STATE_DIR
# database:// installs and directly executes this package, even when the main
# lane talks to an already-running HTTP worker.
export VGI_DATABASE_PACKAGE_WORKER="$WORKER"

case "$TRANSPORT" in
  stdio)
    # Subprocess transport (the primary lane) — spawns a fresh worker process
    # per DuckDB connection.
    export VGI_TEST_WORKER="$WORKER"
    export VGI_VERSIONED_WORKER="$VERSIONED"
    export VGI_VERSIONED_TABLES_WORKER="$VERSIONED_TABLES"
    export VGI_ATTACH_OPTIONS_WORKER="$ATTACH_OPTIONS"
    # Same worker: it also serves the `attach_options_required` catalog, whose
    # gated ATTACH is asserted separately (upstream split those assertions out
    # of the shared attach_options_echo.test behind this env var).
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    # Serve the versioned catalogs over HTTP too: attach/versioned_tables_*_http
    # and versioning_http attach an http:// worker regardless of the main transport.
    boot_http_worker "$VERSIONED_TABLES"; vth_port="$BOOTED_PORT"
    export VGI_VERSIONED_TABLES_HTTP_WORKER="http://localhost:${vth_port}"
    boot_http_worker "$VERSIONED"; vh_port="$BOOTED_PORT"
    export VGI_VERSIONED_HTTP_WORKER="http://localhost:${vh_port}"
    SUITE_GLOB="test/sql/integration/*"
    ;;
  shm|launch)
    # AF_UNIX launcher transport — the WHOLE suite with every worker fronted by
    # `launch:`, mirroring the vgi Makefile's test_launcher. The point is that
    # the launcher path produces identical query results to the subprocess path,
    # which only a full-suite run demonstrates; this glob used to be
    # launcher/* (2 files / 20 assertions), so the lane never tested the
    # transport it is named for. VGI_REQUIRE_LAUNCHER_TRANSPORT additionally
    # un-skips launcher/*, whose options apply only to the launch: dispatch path
    # (the other lanes skip them via require-env).
    #
    # `shm` is this same lane plus the POSIX shared-memory side channel
    # (VGI_RPC_SHM_SIZE_BYTES, exported by the workflow). It rides the launcher
    # rather than raw subprocess because stdio already covers fork-per-connection
    # and spends most of its wall-clock doing it; re-paying that cost just to
    # exercise shm is waste. The side channel is transport-independent — it is
    # negotiated via the __transport_options__ handshake and carried in POSIX
    # shm, not in the pipe or socket — and engages identically over AF_UNIX
    # (verified locally: the same 18 resolved batches under VGI_RPC_SHM_DEBUG=1
    # on stdio and on launch). This diverges from Makefile test_shm, which
    # layers shm on raw subprocess.
    #
    # The versioned / versioned_tables *http* worker env vars are deliberately
    # left UNSET (as in test_launcher), so attach/versioned_tables_*_http and
    # versioning_http skip here — the stdio lane covers them.
    export VGI_TEST_WORKER="launch:${WORKER}"
    export VGI_VERSIONED_WORKER="launch:${VERSIONED}"
    export VGI_VERSIONED_TABLES_WORKER="launch:${VERSIONED_TABLES}"
    export VGI_ATTACH_OPTIONS_WORKER="launch:${ATTACH_OPTIONS}"
    export VGI_ATTACH_OPTIONS_REQUIRED_WORKER="$VGI_ATTACH_OPTIONS_WORKER"
    export VGI_REQUIRE_LAUNCHER_TRANSPORT=1
    if [ "$TRANSPORT" = "shm" ]; then
      # Both the C++ client and vgi-rpc-go skip shm for batches under
      # VGI_RPC_SHM_MIN_BATCH_BYTES (128 KiB on POSIX by default) because the
      # pipe wins below the crossover. Nearly every batch in this suite is
      # smaller than that, so with the default the lane proves only that the
      # handshake advertises shm — not one batch travels through the segment.
      # Force the gate to 0 so every batch takes the zero-copy path and the
      # lane actually exercises allocate/write/resolve/free.
      export VGI_RPC_SHM_MIN_BATCH_BYTES=0
    fi
    SUITE_GLOB="test/sql/integration/*"
    ;;
  http|vendor|s3)
    # s3: this http lane with direct S3 storage (direct-storage contract v1)
    # on RustFS in docker (ci/start-rustfs.sh), no vendor: the whole suite
    # runs with results over 4 KiB externalized to the bucket and requests
    # over 32 KiB uploaded through the worker's own presigned upload grants.
    if [ "$TRANSPORT" = "s3" ]; then
      # shellcheck source=/dev/null
      source "$HERE/start-rustfs.sh"
    fi
    # vendor: this http lane with vgi-rpc's fake blob vendor. The extension's
    # test/start_fake_blob_vendor.sh starts it (uvx, pinned commit) and exports
    # VGI_BLOB_VENDOR_URL / _TOKEN, VGI_RPC_EXTERNALIZE_THRESHOLD_BYTES,
    # VGI_RPC_MAX_REQUEST_BYTES, VGI_RPC_MAX_UPLOAD_BYTES,
    # VGI_STORAGE_EXTERNALIZE(_BYTES) and VGI_TEST_ALLOW_LOOPBACK_EXTERNAL_LOCATIONS
    # before the workers boot, so the whole suite runs with results over 4 KiB
    # as vendor pointers, requests over 32 KiB uploaded through vendor URLs and
    # storage values over 4 KiB kept in the vendor; external_storage/ then
    # checks those paths directly (blob_test catalog, examples/blobtest).
    if [ "$TRANSPORT" = "vendor" ]; then
      # shellcheck source=/dev/null
      source "$VGI_SRC/test/start_fake_blob_vendor.sh"
      # A file, not a trap: the EXIT trap is cleanup(), which kills the
      # workers; the vendor is one more background process to stop there.
      printf '%s\t0\tfake-blob-vendor\t\n' "$VGI_FAKE_BLOB_VENDOR_PID" >> "$BG_PIDS_FILE"
      # Protocol 3.4 large values (test/sql/external_storage/arguments_ref*.test):
      # this worker resolves argument references and carries its init as a
      # StateRef, and the pinned fake vendor has the delete-object route.
      export VGI_WORKER_ARGUMENTS_REF=1 VGI_WORKER_INIT_STATE_REF=1 VGI_FAKE_VENDOR_DELETE_ROUTE=1
    fi
    # Whole-suite-over-HTTP (mirrors make test-http). Every ATTACH goes over
    # http://, so staging injected `LOAD httpfs` (AWK_HTTP=1) and dropped the
    # http-incompatible files. VGI_REQUIRE_LAUNCHER_TRANSPORT is NOT set (the
    # launcher-only tests must skip on this lane).
    #
    # Only the main worker is booted as an http server. The versioned /
    # versioned_tables http-worker env vars are deliberately left UNSET, so the
    # attach/versioned_tables_*_http and versioning_http tests skip (require-env)
    # — they are covered over http on the stdio lane, which boots those workers.
    # (Running three concurrent http workers under the full-suite load destabilises
    # the secondary workers; the single-worker http lane is reliable.)
    boot_http_worker "$WORKER" 1; port="$BOOTED_PORT"
    export VGI_TEST_WORKER="http://localhost:${port}"
    # The txfix fixture runs over http too (its own server): the writable_tx
    # tests assert the hooks and functions see the same plaintext transaction
    # id although it travels sealed.
    boot_http_worker "$WRITABLE_TX" 1; txfix_port="$BOOTED_PORT"
    export VGI_WRITABLE_TX_WORKER="http://localhost:${txfix_port}"
    SUITE_GLOB="test/sql/integration/*"
    ;;
  *)
    echo "::error::unknown TRANSPORT=$TRANSPORT (expected stdio|shm|launch|http|vendor|s3)"; exit 1 ;;
esac

# ---------------------------------------------------------------------------
# Skip contract + executed-case floor.
#
# haybarn-unittest exits 0 whether one test skipped or every test did: a failed
# `require` / `require-env` is a SKIP, not an error. So "All tests passed" is
# not evidence anything ran — a dead shared worker, an empty stage (the bash 3.2
# empty-array bug), or a mis-wired env var all read as green while the suite
# quietly tested nothing. Two guards close that gap (summarize_run, below):
#
#   * every skip reason must be named in EXPECTED_SKIP_REASONS — an unlisted
#     reason (e.g. a whole-suite `require httpfs`) fails the lane;
#   * the count of executed cases must stay above MIN_EXECUTED — the signature
#     of a silent collapse is this number falling off a cliff.
#
# The strings are the exact reasons the runner prints under "Skipped tests for
# the following reasons:". These are the fixtures / lanes vgi-go deliberately
# does not stand up; each is a legitimate, load-bearing skip.
EXPECTED_SKIP_REASONS=(
  'require-env VGI_BAD_ENUM_WORKER'              # malformed-ENUM fixture, not wired here
  'require-env VGI_BAD_PROTOCOL_WORKER'          # incompatible-protocol fixture, not wired here
  'require-env VGI_RULES_WORKER'                 # vgi-rust multibatch-repro fixture
  'require-env VGI_SCHEMA_RECONCILE_DB'          # schema-reconcile sqlite fixture, not set here
  'require-env VGI_WORKER_SUPPORTS_DYNAMIC_CODE' # dynamic-code registration, not implemented
  'require-env VGI_HTTP_TRANSPORT'               # http-identity tests; vgi-go never sets this flag
  'require-env VGI_HTTP_DISABLE_ZSTD'            # gzip-fallback fixture server
  'require-env VGI_HTTP_NO_COMPRESSION'          # no-compression fixture server (Python-side)
  'require-env VGI_TEST_BEARER_TOKEN'            # bearer-auth fixture server
  'require-env VGI_TEST_COMPANION_TARGET'        # companion-catalog fixture (Python-side)
  'require-env VGI_TEST_ICEBERG'                 # multi_branch_iceberg: needs the iceberg extension + fixture tree
  'require-env VGI_DOCKER_IMAGE'                 # containerised worker lane
  'require-env VGI_DOCKER_TCP_IMAGE'             # containerised worker over TCP
  'require-env VGI_DOCKER_TX_IMAGE'              # containerised writable-tx worker lane
  'require-env VGI_GITHUB_NETWORK_TESTS'         # hits github.com; opt-in only
  'require-env VGI_DATABASE_BUN_WORKER'          # Bun package fixture belongs to its SDK lane
  'require-env VGI_DATABASE_PYTHON_WORKER'       # Python package fixture belongs to its SDK lane
  'require-env VGI_DATABASE_RUST_WORKER'         # Rust package fixture belongs to its SDK lane
  'require-env VGI_MALFORMED_BATCH_WORKER'       # hostile malformed-Arrow fixture (vgi test/support only)
  'require-env VGI_FAULT_WORKER'                # Python-only regression fixture (vgi test/support only)
  'require-env VGI_REGRESSION_WORKER'           # Python-only regression fixture (vgi test/support only)
  'require-env VGI_WRITABLE_STATS_WORKER'       # Python-only regression fixture (vgi test/support only)
  'require-env VGI_ROWID_CONSTRAINT_WORKER'      # hostile rowid-constraint fixture (vgi test/support only)
  'require-env VGI_VISIBILITY_WORKER'            # extension-only visibility fixture (vgi test/support only)
  'require-env VGI_WRITE_CONTRACT_WORKER'        # extension-only write-contract fixture (vgi test/support only)
)
if [ "${RUNNER_LINKS_EXTENSIONS:-0}" = "1" ]; then
  # The development runner omits spatial, and no signed spatial binary is
  # published for its engine hash. Keep the standalone release lane strict.
  EXPECTED_SKIP_REASONS+=('require spatial')
fi
# Engine-gated files (vgi Makefile VGI_ENGINE_TEST_VARS). The native runner
# exports each VGI_ENGINE_* var its engine supports (=1, from the artifact
# manifest): files for engines WITHOUT the feature then skip with
# "require-env-not V"; on an engine lacking it, the files that need it skip with
# "require-env V 1". Exactly one side of each pair runs, as in the vgi Makefile.
for engine_var in VGI_ENGINE_CORRELATED_NAMED_ARGS VGI_ENGINE_DELETE_RETURNING_VIRTUAL_COLUMNS; do
  if [ "${!engine_var:-}" = "1" ]; then
    EXPECTED_SKIP_REASONS+=("require-env-not $engine_var")
  else
    EXPECTED_SKIP_REASONS+=("require-env $engine_var 1")
  fi
done
# Lane-specific additions — a skip that is expected on one lane is a red flag on
# another (e.g. VGI_REQUIRE_LAUNCHER_TRANSPORT skipping on launch would mean the
# launcher tests silently stopped running).
case "$TRANSPORT" in
  stdio)
    # The launcher-only tests skip here (this is not the launcher transport).
    EXPECTED_SKIP_REASONS+=('require-env VGI_REQUIRE_LAUNCHER_TRANSPORT')
    ;;
  shm|launch)
    # The versioned *_http catalogs are booted only on the stdio lane.
    EXPECTED_SKIP_REASONS+=(
      'require-env VGI_VERSIONED_HTTP_WORKER'
      'require-env VGI_VERSIONED_TABLES_HTTP_WORKER'
    )
    ;;
  http|vendor|s3)
    # Over http: launcher tests gate off, and the subprocess-path worker vars
    # are unset (only their _HTTP_ variants would apply, and only the main
    # worker is booted).
    EXPECTED_SKIP_REASONS+=(
      'require-env VGI_REQUIRE_LAUNCHER_TRANSPORT'
      'require-env VGI_VERSIONED_HTTP_WORKER'
      'require-env VGI_VERSIONED_TABLES_HTTP_WORKER'
      'require-env VGI_VERSIONED_WORKER'
      'require-env VGI_VERSIONED_TABLES_WORKER'
      'require-env VGI_ATTACH_OPTIONS_WORKER'
      'require-env VGI_ATTACH_OPTIONS_REQUIRED_WORKER' # rides the attach-options worker, unset here
    )
    if [ "$TRANSPORT" = "vendor" ]; then
      # external_storage/fetch_*.test check the extension's own download client
      # against vgi's test/support probe worker, not this SDK's worker.
      EXPECTED_SKIP_REASONS+=('require-env VGI_EXTERNAL_PROBE_WORKER')
    fi
    ;;
esac

# Floor on executed cases. Deliberately a floor, not an equality — the upstream
# suite grows. Measured 2026-07-24 against Query-farm/vgi @ main: stdio 269,
# launch/shm 263, http 254 executed. The floors sit ~15 below, leaving headroom
# for churn while staying far above the handful a silent collapse would leave.
# stdio dropped by 2 when the two crash-recovery files moved out of the suite
# (vgi test_deferred/crash_recovery/).
case "$TRANSPORT" in
  stdio)      MIN_EXECUTED="${MIN_EXECUTED:-253}" ;;
  shm|launch) MIN_EXECUTED="${MIN_EXECUTED:-250}" ;;
  http|s3)    MIN_EXECUTED="${MIN_EXECUTED:-240}" ;;
  # The http floor plus external_storage/ (7 files run, 3 fetch_* skip).
  vendor)     MIN_EXECUTED="${MIN_EXECUTED:-247}" ;;
esac

cd "$STAGE"

if [ "$PREPROCESS" = "1" ]; then
  echo "Warming the extension cache (vgi from community, deps from core) ..."
  mkdir -p "$STAGE/test"
  # FORCE INSTALL vgi re-downloads the currently-published community build,
  # overriding any older cached copy, so the suite runs against what users can
  # install today (and so a freshly-published extension is picked up immediately).
  cat > "$STAGE/test/_warm.test" <<'EOF'
# name: test/_warm.test
# group: [warm]
statement ok
FORCE INSTALL vgi FROM community;

statement ok
INSTALL httpfs FROM core;

statement ok
INSTALL json FROM core;

statement ok
INSTALL parquet FROM core;

statement ok
INSTALL spatial FROM core;
EOF
  "$HAYBARN_UNITTEST" --test-dir "$STAGE" "test/_warm.test" >/dev/null 2>&1 || echo "::warning::extension warm step did not fully succeed"
  rm -f "$STAGE/test/_warm.test"
fi

# summarize_run <log> — parse the runner's console report and enforce the skip
# contract + accumulate the executed-case count (checked against MIN_EXECUTED
# after all invocations). Returns non-zero on an unexpected skip reason or a
# runner that matched no tests at all (the empty-stage signature).
#
#   total    = the N in the last "[i/N] (..%):" progress line (cases staged)
#   skipped  = the sum of the "Skipped tests for the following reasons:" block
#   executed = total - skipped
TOTAL_EXECUTED=0
summarize_run() {
  local log="$1" total skipped executed rc=0 reason
  if grep -q 'No test cases matched\|No tests ran' "$log"; then
    echo "::error::the runner matched no test cases — the glob or the staging is wrong" \
         "(an empty stage still exits 0). transport=$TRANSPORT"
    return 1
  fi
  total="$(sed -n 's/^\[[0-9]*\/\([0-9]*\)\].*/\1/p' "$log" | tail -1)"
  [ -n "$total" ] || { echo "::error::could not parse a test-case total out of the report"; return 1; }
  skipped="$(awk '
    /^Skipped tests for the following reasons:/ { in_block = 1; next }
    in_block && /^[[:space:]]*$/               { in_block = 0; next }
    in_block && match($0, /: [0-9]+[[:space:]]*$/) { n += substr($0, RSTART + 2) }
    END { print n + 0 }' "$log")"
  executed=$(( total - skipped ))
  echo "  executed: $executed / $total   skipped: $skipped   (transport=$TRANSPORT)"
  # Every skip reason must be on the allowlist; an unlisted one fails the lane.
  if [ "$skipped" -gt 0 ]; then
    while IFS= read -r reason; do
      [ -n "$reason" ] || continue
      if printf '%s\n' "${EXPECTED_SKIP_REASONS[@]}" | grep -qxF "$reason"; then
        continue
      fi
      echo "::error::unexpected skip reason '$reason'. Either a gate regressed and a" \
           "whole file silently stopped running, or this skip is legitimate — if so add" \
           "it to EXPECTED_SKIP_REASONS in ci/run-integration.sh with the reason why."
      rc=1
    done < <(awk '
      /^Skipped tests for the following reasons:/ { in_block = 1; next }
      in_block && /^[[:space:]]*$/               { in_block = 0; next }
      in_block && match($0, /: [0-9]+[[:space:]]*$/) { print substr($0, 1, RSTART - 1) }' "$log")
  fi
  TOTAL_EXECUTED=$(( TOTAL_EXECUTED + executed ))
  return "$rc"
}

# run_unittest <glob...> — run one haybarn-unittest invocation, streaming its
# report, then fail on anything its exit code cannot express: a fatal-signal
# report a fork()ed child printed against the parent's counters (invisible to
# the exit code by construction), an unexpected skip, or an empty stage.
run_unittest() {
  local log rc=0
  log="$(mktemp)"
  # `&& rc=0 || rc=${PIPESTATUS[0]}` keeps the suite's own exit code without
  # tripping errexit and without a trailing `|| true` (which, as a new simple
  # command, would overwrite PIPESTATUS with 0 — the accounting must still run
  # when the suite itself failed).
  "$HAYBARN_UNITTEST" --test-dir "$STAGE" --test-config "$TEST_CONFIG" "$@" 2>&1 | tee "$log" && rc=0 || rc="${PIPESTATUS[0]}"
  if grep -q 'due to a fatal error condition' "$log"; then
    echo "::error::a forked child ran the test harness's signal handler (see the" \
         "'fatal error condition' block above). The parent exited $rc and would" \
         "otherwise have passed. This is invisible to the exit code by construction."
    rc=1
  fi
  summarize_run "$log" || rc=1
  rm -f "$log"
  return "$rc"
}

# Run the whole lane in one invocation, streaming the native sqllogictest report
# (a progress line per file + the final "All tests passed (.. N assertions ..)"
# summary). Out-of-scope tests were dropped at staging, so the glob never
# matches them; any failed assertion exits non-zero and fails the job.
echo "Running suite ($SUITE_GLOB, transport=$TRANSPORT) ..."
suite_rc=0
run_unittest "$SUITE_GLOB" || suite_rc=$?
if [ "$TRANSPORT" = "vendor" ]; then
  # Its own invocation, after the suite: the files compare the vendor's
  # lane-wide counters around each query and arm download faults, so nothing
  # else may share the vendor while they run (the runner is serial).
  echo "Running test/sql/external_storage/* (transport=$TRANSPORT) ..."
  run_unittest "test/sql/external_storage/*" || suite_rc=$?
  # The server-env files, each against its own worker booted with the
  # environment it declares (e.g. a 1-byte object cache for a cold cache).
  for f in "$STAGE"/test/sql/external_storage_server_env/*.test; do
    [ -f "$f" ] || continue
    rel="test/sql/external_storage_server_env/$(basename "$f")"
    env_pairs="$(head -40 "$f" | sed -n 's/^#[[:space:]]*server-env:[[:space:]]*\([A-Za-z_][A-Za-z0-9_]*=[^[:space:]]*\)[[:space:]]*$/\1/p')"
    echo "Running $rel (transport=$TRANSPORT, own worker: $(echo $env_pairs)) ..."
    port=""
    (
      for pair in $env_pairs; do export "$pair"; done
      boot_http_worker "$WORKER" 0 && echo "$BOOTED_PORT" > "$STAGE/server_env_port"
    ) && port="$(cat "$STAGE/server_env_port")"
    if [ -z "$port" ]; then
      echo "::error::could not boot a worker for $rel"; suite_rc=1; continue
    fi
    VGI_TEST_WORKER="http://localhost:${port}" run_unittest "$rel" || suite_rc=$?
  done
fi
assert_bg_workers_alive || suite_rc=1

# The executed-case floor — see MIN_EXECUTED above.
if [ "$TOTAL_EXECUTED" -lt "$MIN_EXECUTED" ]; then
  echo "::error::only $TOTAL_EXECUTED test cases executed on the $TRANSPORT lane," \
       "floor is MIN_EXECUTED=$MIN_EXECUTED. This is the signature of a suite-wide" \
       "silent skip (a failed require is a SKIP, not an error). Do NOT lower the floor" \
       "to make this pass — find what stopped running."
  suite_rc=1
else
  echo "Executed $TOTAL_EXECUTED test cases (floor $MIN_EXECUTED) on the $TRANSPORT lane."
fi

# Coverage report. Fire the EXIT trap now (kill the background HTTP workers) so
# they flush their pods before we read GOCOVERDIR, then summarise. Done even on
# failure — coverage of a failing run is still useful — but the suite's exit
# code is preserved.
if [ "${COVERAGE:-0}" = "1" ]; then
  # SIGTERM the HTTP workers and wait for them to exit — graceful shutdown flushes
  # their coverage pods. They're direct children of this shell (boot_http_worker
  # is not wrapped in $(...)), so `wait` blocks until each has finished writing.
  trap - EXIT
  while IFS="$(printf '\t')" read -r p _ _ _; do
    [ -n "$p" ] && kill "$p" 2>/dev/null || true
  done < "$BG_PIDS_FILE"
  while IFS="$(printf '\t')" read -r p _ _ _; do
    [ -n "$p" ] && wait "$p" 2>/dev/null || true
  done < "$BG_PIDS_FILE"
  # Launcher-spawned workers are children of the C++ launcher, not of this
  # shell, and they idle for 300s before self-shutdown — well past the end of
  # the job, so nothing would flush their meta-data pod (covflush's periodic
  # snapshot writes counters only; the runtime writes covmeta at exit). SIGTERM
  # them so covflush's handler runs and each exits cleanly with both pods.
  if [ -n "$LAUNCH_PREFIX" ]; then
    pkill -TERM -f "$BIN_DIR/vgi-example-" 2>/dev/null || true
    sleep 2
  fi
  echo "=== coverage (transport=$TRANSPORT, pods in $GOCOVERDIR) ==="
  if ls "$GOCOVERDIR"/covcounters.* >/dev/null 2>&1; then
    go tool covdata percent -i="$GOCOVERDIR" || echo "::warning::covdata percent failed"
    if [ -n "${COVERAGE_OUT:-}" ]; then
      go tool covdata textfmt -i="$GOCOVERDIR" -o "$COVERAGE_OUT" \
        && echo "wrote profile: $COVERAGE_OUT" || echo "::warning::covdata textfmt failed"
    fi
  else
    echo "::warning::no coverage pods in $GOCOVERDIR (were workers built with 'make build COVER=1'?)"
  fi
fi

exit "$suite_rc"
