<p align="center">
  <img src="https://raw.githubusercontent.com/Query-farm/vgi-go/main/docs/vgi-logo.png" alt="Vector Gateway Interface logo" width="320">
</p>

<h1 align="center">VGI for Go</h1>

<p align="center">
  Add your own functions and tables to DuckDB with Go and Apache Arrow.<br>
  Built by <a href="https://query.farm">🚜 Query.Farm</a>
</p>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-go/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-go/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://pkg.go.dev/github.com/Query-farm/vgi-go/vgi"><img src="https://pkg.go.dev/badge/github.com/Query-farm/vgi-go/vgi.svg" alt="Go Reference"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Query%20Farm%20Source--Available-blue" alt="License"></a>
</p>

Go SDK for the **VGI** (Vector Gateway Interface) protocol. VGI lets DuckDB
call user-defined scalar / table / aggregate / table-in-out functions hosted
in an external worker process over Arrow IPC.

- Sibling reference port (Python): [`vgi-python`](https://github.com/Query-farm/vgi-python)
- DuckDB extension: [`vgi`](https://github.com/Query-farm/vgi)

## Start a new worker

The fastest way to a new Go worker is the
[**vgi-starter-go**](https://github.com/Query-farm/vgi-starter-go) template: a complete,
tested worker with a scalar, a table function and a paginated REST API example, recipes for
common data-engineering tasks, SQL and unit tests, metadata that scores 100 on
[vgi-lint](https://github.com/Query-farm/vgi-lint-check), CI, Docker, signed release workflows,
and an `AGENTS.md` for coding agents.

```bash
gh repo create my-worker --template Query-farm/vgi-starter-go --private --clone
cd my-worker
make init NAME=my_worker   # rename the catalog, package and binary
make check                 # everything CI runs
```

Or click **Use this template** on GitHub. See
[starter templates](https://query.farm/vgi/docs/concepts/starter-templates/) for details. The
rest of this README covers the SDK itself.

## Install

```bash
go get github.com/Query-farm/vgi-go/vgi
```

Requires Go 1.26+. All transports require the pinned FlatBuffers producer fix
below until [google/flatbuffers#9414](https://github.com/google/flatbuffers/pull/9414)
is released. Without it, dictionary fields combined with Arrow metadata can
produce invalid IPC schemas that strict readers reject.

Go does **not** inherit a dependency's `replace` directives. Add this replacement
to your application's own `go.mod`, including for stdio and HTTP workers:

```go
replace github.com/google/flatbuffers => github.com/Query-farm/flatbuffers v25.12.20-queryfarm.1+incompatible
```

The [Query Farm release](https://github.com/Query-farm/flatbuffers/releases/tag/v25.12.20-queryfarm.1)
pins the same commit as the previous personal fork (`0acd09bcd1ff`). The wire protocol is unchanged.
The default stdio and HTTP transports can use upstream
`github.com/apache/arrow-go/v18`.

### Embedded engine (optional)

The core `vgi` package is pure Go: a worker that does not evaluate pushed-down
filters builds with `CGO_ENABLED=0` and no C compiler (a minimal worker is
about 38 MB). Evaluating filters -- `ExpressionFilter.Evaluate`,
`PushdownFilters.Evaluate`/`Apply`, and any function with
`AutoApplyFilters: true` -- needs the embedded Haybarn 2.0 (DuckDB 2.0) engine.
Link it with one blank import:

```go
import _ "github.com/Query-farm/vgi-go/vgi/exprduckdb"
```

Without it, evaluation returns `vgi.ErrExpressionEvaluatorNotLinked`, and a
worker with an `AutoApplyFilters` function refuses to start with that error.
`exprduckdb` uses [`haybarn-go`](https://github.com/Query-farm-haybarn/haybarn-go)
through cgo, so those builds need `CGO_ENABLED=1` and a C compiler, and the
binary carries the engine (about 106 MB). Prebuilt engine libraries cover
darwin-arm64, linux-amd64, linux-arm64 and windows-amd64; Haybarn 2.0 has no
macOS x86_64 build. The library modules resolve from
`haybarn-extensions.query.farm/go` (also served by proxy.golang.org), so a
restricted `GOPROXY` must allow one of them.

### Shared-memory transport (optional)

The zero-copy shared-memory side channel (`VGI_RPC_SHM_SIZE_BYTES`) requires the
Query.Farm Arrow fork, which adds RecordBatch custom-metadata support used by the
shm pointer-batch protocol. Because Go `replace` directives do not propagate to
importers, a project that enables SHM must add the replace to its **own** `go.mod`:

```
replace github.com/apache/arrow-go/v18 => github.com/Query-farm/arrow-go/v18 v18.0.0-20260220022719-2d45cbd918a4
```

The Arrow replacement is additional to the FlatBuffers replacement above.
stdio and HTTP do not require the Arrow fork.

## Quickstart

A minimum-viable worker — a scalar that adds two integers:

```go
package main

import (
    "context"

    "github.com/Query-farm/vgi-go/vgi"
    "github.com/apache/arrow-go/v18/arrow"
    "github.com/apache/arrow-go/v18/arrow/array"
)

type AddInts struct{}

type addArgs struct {
    A int64 `vgi:"pos=0,const=false,doc=Left operand"`
    B int64 `vgi:"pos=1,const=false,doc=Right operand"`
}

func (*AddInts) Name() string               { return "add_ints" }
func (*AddInts) Metadata() vgi.FunctionMetadata {
    return vgi.FunctionMetadata{
        ArgumentMonotonicity: []vgi.ArgumentMonotonicity{
            vgi.ArgumentMonotonicityStrictlyIncreasing,
            vgi.ArgumentMonotonicityStrictlyIncreasing,
        },
    }
}

func (*AddInts) OnBindTyped(_ *addArgs, _ *vgi.BindParams) (*vgi.BindResponse, error) {
    return vgi.BindResult(arrow.PrimitiveTypes.Int64)
}

func (*AddInts) ProcessTyped(_ context.Context, _ *addArgs, params *vgi.ProcessParams, batch arrow.RecordBatch) (arrow.RecordBatch, error) {
    return vgi.MapAllColumns(params, batch, array.NewInt64Builder,
        func(cols []arrow.Array, i int) int64 {
            return vgi.GetInt64Value(cols[0], i) + vgi.GetInt64Value(cols[1], i)
        })
}

func main() {
    w := vgi.NewWorker(vgi.WithCatalogName("demo"))
    w.RegisterScalar(vgi.AsScalarFunction[addArgs](&AddInts{}))
    w.RunStdio()
}
```

`ArgumentMonotonicity` is optional and scalar-only. When present, its entries
follow the ordered argument declarations: fixed, defaulted, and constant
arguments each use one slot, and a vararg declaration uses one slot regardless
of call-time expansion. Named SQL argument order does not reorder the list.

Build it (`go build -o my-worker .`), then install the VGI extension, attach the
worker, and call the function from DuckDB:

```sql
INSTALL vgi FROM community;
LOAD vgi;

-- Attach the worker as a catalog. The first argument is the worker's catalog
-- name (WithCatalogName above); LOCATION is the command DuckDB runs to launch it.
ATTACH 'demo' AS demo (TYPE vgi, LOCATION './my-worker');

SELECT demo.add_ints(2, 3); -- => 5
```

`LOCATION` also accepts `http://…`/`https://…` for an HTTP worker, or a
`launch:` command for the AF_UNIX transport.

### Schemas and catalogs

Every registered function has exactly one home: a `(catalog, schema)` pair.
A plain `Register*` call homes it in the worker's own catalog and default schema
(`main`); registration can name either dimension instead:

```go
w.RegisterScalar(&MainImpl{})                     // demo.main.collide
w.RegisterScalarInSchema("data", &DataImpl{})     // demo.data.collide
w.RegisterScalarForCatalog("other", &OtherImpl{}) // other.main.collide
```

A function name is not a unique key, so both the catalog listing and bind
dispatch resolve the whole `(catalog, schema, name)` triple, exactly — there is
no "visible everywhere" tier. `demo.data.collide(x)` reaches the `data`
implementation and never the `main` one, and a call arriving through catalog
`other` reaches only what `other` owns. Same-name registrations *within* one
schema stay overloads, resolved by argument signature as before.

The one bind that legitimately names no schema is a COPY handler's: COPY formats
are advertised at catalog level, not inside a schema. Such a bind resolves by
name within the catalog, and errors naming the schemas involved if that name is
declared in more than one.

### Table functions and visibility (protocol 3.3)

Every function a `CatalogTable` names -- its scan `Function` and its
`InsertFunction` / `UpdateFunction` / `DeleteFunction` -- is always sent in the
worker's function listing, so the extension knows its capabilities (projection
and filter pushdown, required secrets, `has_finalize`, ...). Each listed
`FunctionInfo` carries a `visibility` the SDK sets for you:

- write functions are always `table_only`;
- a table's scan `Function` is `table_only` unless the table sets
  `ExposeScan: true`, or you also register the function with `RegisterTable`;
- every other function is `public`.

A `table_only` function backs its tables but is absent from
`duckdb_functions()` and cannot be called from SQL, not even fully qualified:

```go
w.RegisterCatalogTable("main", vgi.CatalogTable{
	Name:       "labels",
	Columns:    labelsSchema,
	Function:   vgi.AsTableFunction[scanState](labelsScan{}),
	ExposeScan: true, // labels_scan() is also callable from SQL
})
```

A table's scan `Function` and write functions are homed in the table's own
schema. Each such name must denote one function per schema: several tables may
share one function, and tables in different schemas may each use their own
function of the same name, but registering a different function under a name
already used in that schema (by a table, or as your own table function) panics
at startup.

`RegisterTableUnlisted` registers a function as `table_only` directly; it is
needed only for functions that tables name dynamically (from a
`ScanFunctionGetHandler`, `TableGetHandler` or `SchemaContentsHandler`).

### Table constraints and nullability

A table's constraints are facts its provider attests, as canonical records
built with `vgi.ConstraintRecord` and set on `CatalogTable.Constraints` /
`TableInfo.Constraints`. DuckDB reads only `ENFORCED` + `ALL_ROWS` records, and
`ConstraintRecord` refuses anything else. The legacy `NotNull`/`Unique`/
`Check`/`PrimaryKey`/`ForeignKey` fields are deprecated and refused.

Arrow nullability is served from the records, so you never edit fields to
match them: `SerializeTableInfo` serves a column (or ordinary-STRUCT child) as
non-nullable exactly when a `NOT_NULL` or `PRIMARY_KEY` record names it, and as
nullable otherwise. A non-nullable output field that nothing attests (Go's
default `arrow.Field`) is served nullable, and the `is_row_id` column is left
alone. Records are checked before serving as the extension checks them at
ATTACH. The checks cover owner and schema, duplicate ids and declared names,
one `PRIMARY KEY`, path resolution, same-schema `FOREIGN KEY` with `NO ACTION`/
`RESTRICT`, and `CHECK` limited to a numeric `column op constant` comparison.

The SDK negotiates `vgi.constraint.records.read.v1` itself when a registered
table carries records. When records come from a handler
(`WithSchemaContentsHandler`, `WithAttachTableGetHandler`, ...), add
`vgi.WithConstraintReadProfile()`. An `AttachValidator` can build its own pair
with `vgi.ReadProfilesDecision`.

Writable (`WritableCatalog`) and in-memory (`MemoryCatalog`) catalogs accept
`CREATE TABLE ... NOT NULL` and record it as an enforced `NOT_NULL` record. The
writable catalog refuses a NULL on INSERT and UPDATE. `PRIMARY KEY`, `UNIQUE`,
`CHECK` and `FOREIGN KEY` are not enforced, so `CREATE TABLE` refuses them. On
a worker with transactions, DuckDB sends a constrained `CREATE TABLE` only
under `vgi.transaction.ddl.v1`, which the writable catalog does not claim.

Generated columns must be `VIRTUAL` and nullable. Their type must be BOOLEAN,
TINYINT..BIGINT or VARCHAR. The expression is limited to the extension's
bounded grammar: literals, column references, `CAST`, comparisons,
`AND`/`OR`/`NOT`, `IS [NOT] NULL`, `COALESCE`, `+ - * % ||`, and `abs`, `lower`,
`upper`. Legacy `generated_expression` metadata is translated to the canonical
form automatically.

### Filtered scan planning (protocol 3.2)

A catalog table whose scan redirects to other sources (`read_parquet` files,
another table function, a companion catalog's table) normally returns its
branches from `WithAttachScanBranchesGetHandler` at bind time, before `WHERE`
exists. Declare `ScanPlanning: vgi.ScanPlanningFiltered` on the `CatalogTable`
(or `TableInfo`) and the client instead calls `catalog_table_scan_branches_get`
once per scan, after collecting the query's predicates on the table, and sends
them as `pushdown_filters`. They reach the planning hook decoded against the
table's declared columns:

```go
vgi.WithAttachScanBranchesPlanHandler(func(attach []byte, schema vgi.SchemaPath, name string,
    atUnit, atValue *string, filters *vgi.ScanPlanningFilters) (*vgi.ScanBranchesResult, bool, error) {
    var branches []vgi.ScanBranch
    for _, f := range manifest { // f.Stats: []vgi.BranchColumnStatistics
        if filters.MayMatchBranch(f.Stats) { // nil filters (none collected) match everything
            branches = append(branches, vgi.ScanBranch{FormatName: &parquet, FormatLocations: []string{f.URL},
                RowCount: &f.Rows, ColumnStatistics: f.Stats})
        }
    }
    return &vgi.ScanBranchesResult{Branches: branches}, true, nil // zero branches = no rows
})
```

Returning `(nil, false, nil)` falls through to the scan-branches handler, which
ignores the filters, so existing workers behave unchanged. Every predicate is
advisory and re-applied by the client: return any superset of the files that
could match, never fewer. `filters.Decode()` gives the full `*PushdownFilters`.
`ScanBranch.RowCount` / `ColumnStatistics` let the client prune branches
itself (for "bind" tables too). Statistics are claims about every row, so leave
a column out rather than guess. `vgi.BranchColumnStatistics` is safe by
default: its zero value claims NULLs are possible and values are present; set
`NoNulls` or `AllNull` only when known (`AllNull` with `Min`/`Max` or `NoNulls`
is refused). A filtered table cannot have a `Function` (it would inline a fixed
scan). The spec is vgi-python's
`docs/protocol/scan-planning.md`.

### Attach options

`vgi.WithAttachOptions(...)` declares the options a caller may pass at ATTACH
time. `Required: true` marks one the catalog cannot be attached without.
**Credential options (API keys, tokens, passwords) must be declared
`Secret: true`.** Credentials are passed inline as attach options. The DuckDB
extension redacts a secret option's value from `duckdb_databases()`, keeps only
a salted hash of it in its cache key, and never logs it; clients mask it and
keep it out of exported configuration. To keep the credential out of the SQL
text, write it as an expression:

```go
w := vgi.NewWorker(vgi.WithAttachOptions(
	vgi.AttachOptionSpec{Name: "api_key", Description: "API key",
		Type: arrow.BinaryTypes.String, Required: true, Secret: true},
))
```

```sql
ATTACH 'sales' (TYPE vgi, LOCATION 'https://worker.example.com',
    api_key getenv('SALES_API_KEY'));
```

`Secret` combines with `Required`. A secret option may declare a default, but
normally has none, since the default is published to every client.

`vgi_attach_ticket` is reserved for [attach tickets](#attach-tickets-vgiattach_ticketsv1):
a worker declaring an option of that name (any case) refuses to start.

Functions and transaction hooks read the ATTACH's options, **secret ones
included**, with `AttachOptions()` on `BindParams`, `InitParams`,
`ProcessParams`, `AggregateProcessParams` and `TransactionHookContext`:

```go
func (f *myScan) Process(ctx context.Context, p *vgi.ProcessParams, st *state, out *vgirpc.OutputCollector) error {
	key, ok := p.AttachOptions().String("api_key") // also Bool, Int64, Float64, Value
	...
}
```

The SDK records the declared options in the attach value it mints and
encrypts the secret ones there (XChaCha20-Poly1305, bound to that ATTACH),
under a key the client never has: `WithAttachSecretOptionsKey`, else the HTTP
signing key (`VGI_SIGNING_KEY`) on HTTP, else a host-local key file shared by
the user's VGI workers (`$VGI_ATTACH_SECRET_KEY_FILE`, else
`$XDG_RUNTIME_DIR/vgi/attach-secret-options.key`, else
`<temp>/vgi-<user>/attach-secret-options.key`; 32 bytes, mode 0600, created on
first use). Workers that serve the same ATTACH must share that key. **Never
put a credential into your own attach bytes** (`AttachDecision.AttachOpaqueData`)
or into bind opaque data or function state: read it through `AttachOptions()`.
A catalog that only needs to tell credentials apart can keep a digest instead.

An `AttachValidator` can still put other per-ATTACH data into
`AttachDecision.AttachOpaqueData`; functions read it back as
`BindParams.AttachOpaqueData` / `InitParams.AttachScope` /
`ProcessParams.AttachScope`, hooks as `TransactionHookContext.AttachOpaqueData`.
Over HTTP the SDK seals the attach value, so a client can neither read nor
forge it.

### Writable catalog tables

A `CatalogTable` accepts DML through table in-out functions declared on it:
`InsertFunction`, `UpdateFunction`, `DeleteFunction`, with
`WriteResultModes` giving each one's richest result mode (`count` < `rows` <
`changes`; default `count`). The SDK registers the functions, serves
`write_result_modes`, inlines the functions on `TableInfo`, and answers
`catalog_table_*_function_get` (a table without the function fails with
`... does not support UPDATE`).

UPDATE and DELETE identify rows by a row-id column: add `vgi.RowIDField("", nil)`
(`rowid BIGINT`, marked `is_row_id`) to `Columns` and emit it from the scan
`Function`, which must declare `ProjectionPushdown`. An update function gets
`rowid` plus the SET columns, a delete function `rowid`, an insert function the
user columns. A write function declares `vgi.WriteOptionsArgSpec()`, reads the
requested mode with `vgi.ParseWriteOptions(params.Args)`, binds
`vgi.WriteResultSchema(mode, columns)` and emits
`vgi.WriteResultBatch(mode, columns, oldRows, newRows)`:

```go
w.RegisterCatalogTable("main", vgi.CatalogTable{
	Name:           "items",
	Columns:        itemsWithRowID, // user columns + vgi.RowIDField("", nil)
	Function:       vgi.AsTableFunction[scanState](itemsScan{}),
	UpdateFunction: vgi.AsTableInOutFunction[updState](itemsUpdate{}),
	WriteResultModes: map[vgi.WriteOp]vgi.WriteResultMode{
		vgi.WriteOpUpdate: vgi.WriteResultRows,
	},
	Constraints: itemsConstraints,
})
```

A writable table that carries constraint records makes the catalog negotiate
`vgi.constraint.enforce.v1` (DuckDB refuses to write to a constrained table
without it). Its write functions must then keep the ENFORCED constraints, e.g.
refuse NULLs in NOT NULL columns and changes to primary-key columns. Tables
served by handlers opt in with `vgi.WithConstraintEnforceProfile()`.
`examples/writable_tx` is a complete worker.

What a write function sees (protocol 3.3):

- **One call per statement.** An INSERT, UPDATE or DELETE opens one call of
  its write function and streams every batch into it (a large INSERT ...
  SELECT is several batches of one call); with `FunctionMetadata.HasFinalize`
  the call's `Finalize` runs once, after the last batch, and never after a
  failed statement. Validate a batch before applying any of it: on a
  non-transactional attach, batches already applied stay applied when a later
  one fails.
- **write_options carries only `result_mode`.** The former `on_conflict` /
  `on_conflict_columns` are gone (`WriteOptions.OnConflict` is always
  `"throw"`, now deprecated): DuckDB rewrites every `INSERT ... ON CONFLICT`
  and `INSERT OR REPLACE` into a MERGE before the catalog sees it.
- **MERGE is emulated** with the table's ordinary write functions: one call
  per INSERT/UPDATE/DELETE action, each receiving exactly what the plain
  statement would (UPDATE: evaluated SET values plus `rowid`). It needs a row
  id, and its calls are atomic together only on a transactional attach.
- **DELETE** may repeat a row id across matches (`DELETE ... USING`); count
  each row once.
- **Scans should read a snapshot** when they start, so `INSERT INTO t SELECT
  ... FROM t` does not see its own rows.

Catalogs served by handlers rather than `WritableCatalog` answer
`CREATE TABLE` / `DROP TABLE` with `vgi.WithAttachTableCreateHandler` /
`vgi.WithAttachTableDropHandler`. The create handler reports `created`: false
when `IF NOT EXISTS` found an existing table (CTAS then inserts nothing). Their
dynamically named scan and write functions register with
`RegisterTableUnlisted` / `RegisterTableInOutUnlisted` (sent `table_only`).
`examples/simple_writable` is a complete example.

### Transactions

`vgi.WithSupportsTransactions(true)` reports `supports_transactions` on every
ATTACH; to decide per ATTACH (say, from an ATTACH option), set
`AttachDecision.SupportsTransactions` instead. On such an ATTACH, DuckDB calls
the worker at BEGIN, COMMIT and ROLLBACK (autocommit statements included) and
threads the transaction id to every function, which reads it as
`BindParams`/`InitParams`/`ProcessParams.TransactionOpaqueData`.
`vgi.WithTransactionHooks` runs your code at those points:

```go
vgi.WithTransactionHooks(vgi.TransactionHooks{
	Begin: func(ctx context.Context, tx vgi.TransactionHookContext) ([]byte, error) {
		return newTxID(), nil // nil: no transaction for this ATTACH
	},
	Commit: func(ctx context.Context, tx vgi.TransactionHookContext) error {
		return store.Apply(tx.TransactionOpaqueData) // an error fails COMMIT with its message
	},
	Rollback: func(ctx context.Context, tx vgi.TransactionHookContext) error {
		return store.Discard(tx.TransactionOpaqueData)
	},
})
```

Without a `Begin` hook the SDK mints a random 16-byte id. Hooks and functions
see the same plaintext id on every transport; over HTTP it travels sealed and
bound to its ATTACH, so a client cannot forge one.

## Function shapes

| Shape                   | Interface                                        | Use case                              |
| ----------------------- | ------------------------------------------------ | ------------------------------------- |
| Scalar                  | `ScalarFunction`, `TypedScalarFunc[A]`           | 1:1 row mapping                       |
| Table generator         | `TableFunction`, `TypedTableFunc[S]`             | Row generator (no streamed input)     |
| Table-in-out            | `TableInOutFunction`                             | Stream input rows → output rows       |
| Table-buffering         | `TableBufferingFunction`                         | Sort / aggregate / join-style buffer  |
| Aggregate               | `AggregateFunction`                              | Cumulative state + final emit         |

Pick the typed variants (`TypedScalarFunc`, `TypedTableFunc`) when you want
the framework to derive `ArgumentSpecs` from a Go struct with `vgi:"..."`
tags. See `examples/scalar/add_values.go` and `examples/table/sequence.go`.

A table-in-out function answers each input batch with one emit. To answer one
input with several (one upstream API page per reply), emit each but the last
with `vgi.WithMoreOutput(true)` and implement `Resume` (`TypedTableInOutResumer[S]`):
the framework calls it for each next reply. `Resume` gets no input, so the
state `S` holds the resume position; over HTTP it travels in the stream's state
token, so keep positions there, not output rows. A blended function
(`InputFromArgs`) may also cap the input rows per call with
`FunctionMetadata.InputRowsPerCall`. See `examples/table_in_out/paged.go`.

## Logging

Workers emit structured logs through named slog loggers (`vgi`, `vgi.worker`,
`vgi.catalog`, `vgi.rpc`, `vgi.client`, `vgi.filter_pushdown`). Configure them
with the standard CLI flags by registering them in `main()`:

```go
fs := flag.CommandLine
logFlags := vgi.RegisterLoggingFlags(fs)
flag.Parse()
if err := logFlags.Apply(); err != nil {
    log.Fatal(err)
}
```

Then:

```bash
./my-worker --log-level=debug --log-format=json
./my-worker --log-logger=vgi.catalog --log-logger=vgi.rpc
VGI_WORKER_DEBUG=1 ./my-worker        # equivalent to --debug
```

Env-var fallbacks: `VGI_LOG_LEVEL`, `VGI_LOG_FORMAT`, `VGI_LOG_LOGGER`,
`VGI_WORKER_DEBUG`.

## Errors

The SDK defines a few error types that surface clean RPC-error messages to
DuckDB rather than the generic `RuntimeError`:

- `ArgumentError` — bad / missing argument at bind time
- `SchemaValidationError` — schema mismatch with per-field detail
- `TypeBoundError` — column type doesn't satisfy a declared type predicate
- `WorkerPanicError` — captured panic from user code; worker stays alive

Panics inside user functions during `bind`, `init`, `cardinality`, and
`statistics` dispatch are recovered automatically.

## Hosting more protocols

A worker always hosts `vgi.v3` and `vgi_rpc.Reflection.v1`. To host another
application protocol beside them -- a reporting protocol, say -- return it from
the hosted-protocols hook. Define it the way vgi-rpc-go defines any protocol:

```go
w := vgi.NewWorker(
    vgi.WithHostedProtocols(func() ([]*vgirpc.Server, error) {
        reports := vgirpc.NewProtocol("acme.Reports.v1")
        vgirpc.Unary(reports, "status", reportStatus)
        return []*vgirpc.Server{reports}, nil
    }),
)
```

The hook is called once when the worker's server is built and may read
configuration; what it returns is hosted after `vgi.v3` on **every** transport
(stdio, unix, TCP, HTTP) and fixed for the life of the process. It cannot
change `vgi.v3`: every request routes on its protocol name. A returned protocol
named under the reserved `vgi_rpc.` prefix, named `vgi.v3`, or named twice
stops the worker from starting, with an error naming the hook.

## Identity (`vgi_rpc.Identity.v2`)

A worker can resolve opaque bearer credentials to principals for a reverse
proxy (`introspect_token`), and mint short-lived grants for the calling user
(`issue_grant`), by opting in with `vgi.WithIdentity`:

```go
w := vgi.NewWorker(vgi.WithIdentity(vgirpc.IdentityConfig{
    ResolveToken: func(token string) (vgirpc.TokenIdentity, bool, error) {
        row, err := apiKeys.Lookup(token)
        if err != nil {
            // "I could not find out" -- not "the credential is bad".
            return vgirpc.TokenIdentity{}, false, &vgirpc.AuthUnavailableError{Detail: err.Error(), RetryAfter: 5}
        }
        if row == nil {
            return vgirpc.TokenIdentity{}, false, nil // the store answered: unknown
        }
        return vgirpc.NewTokenIdentity(row.Principal), true, nil
    },
    IntrospectPrincipals: []string{"proxy@example.com"},
}))
```

- The protocol is hosted on HTTP only, and only the methods whose hook is set:
  with neither hook it is absent, not hosted-and-refusing.
- `introspect_token` needs an allowlist of principals permitted to ask --
  `IntrospectPrincipals`, or `VGI_INTROSPECT_PRINCIPALS` (comma-separated).
  There is no permissive default; a worker with `ResolveToken` and no allowlist
  **refuses to start**, because "any authenticated caller" lets any user
  resolve any other user's credential to its owner.
- For a **transient** failure (a store or sidecar is down), return
  `*vgirpc.AuthUnavailableError` with a `RetryAfter` -- the error an
  authenticator returns for an outage -- or `*vgirpc.IdentityUnavailableError`.
  The framework sends either as `identity_unavailable` / `UNAVAILABLE` with
  that retry hint as `RetryInfo`, which tells the caller not to negative-cache
  the answer. Return `ok=false` with no error only when the store answered and
  the credential is unknown. Never report an outage as a `ValueError`
  `*RpcError`: `ChainAuthenticate` reads that as "not my credential, try the
  next", so a thirty-second blip becomes a 401 for everyone.

## Sealed grants

`issue_grant` mints a credential for unattended automation to present later as
an ordinary bearer. Configure grant keys and the worker closes that loop
itself: over HTTP it hosts `issue_grant` (minting sealed grants, unless
`WithIdentity` supplies a `MintGrant`) and accepts its own grants back as
`Bearer` credentials, after your `SetAuthenticate` authenticator.

```bash
VGI_RPC_GRANT_KEYS=$(openssl rand -base64 32) ./my-worker --http
./my-worker --http --grant-key "$NEW_KEY" --grant-key "$OLD_KEY"   # first mints, all verify
```

or `vgi.WithGrantKeys(keys)` in code. Optional `VGI_RPC_GRANT_AUDIENCE` and
`VGI_RPC_GRANT_MAX_TTL_SECONDS` (default 7 days). A malformed key stops the
worker at startup.

- A grant authenticates as domain `grant`, its owner's principal, and claims
  `grant_id`, `scopes`, `purpose` -- with no `auth_time`, so a grant can never
  mint another grant.
- Grants are not individually revocable: keep the max TTL short, and remove a
  key to revoke everything it minted.
- A `ResolveToken` hook (`WithIdentity`) is consulted for bearers too: resolved
  means authenticated (domain `token`); unknown falls through to 401; an
  outage is a 503 with your `RetryAfter`.
- Your authenticator must return a `ValueError` `*vgirpc.RpcError` for a bearer
  it does not recognise, or the grant verifier is never reached.

## Attach tickets (`vgi.attach_tickets.v1`)

Protocol version `2.0.0`: `seal_attach` returns `ticket` (utf8) and
`expires_at`, a nullable `timestamp[us, tz="UTC"]` (`*time.Time` in
`vgi.AttachTicketWire`). Version `1.0.0` carried a float64 of unix seconds
with `+Inf` for "no expiry"; the exact major.minor check rejects a `1.0.0`
peer.

A grant says *who* attaches; an attach ticket says *what*. While a user is
attached and logged in, a client calls `seal_attach` and the worker seals the
options the user attached with -- secret ones included -- into a `vgia1.`
ticket only this worker can open. Later a runner holding the user's grant
reattaches with that single option, and never sees an option:

```sql
ATTACH 'sales' AS s (TYPE vgi, LOCATION 'https://worker.example.com',
    vgi_attach_ticket '<ticket>');   -- authenticated by Bearer <grant>
```

- **Hosting.** HTTP only, and only when the signing key is configured
  explicitly (`VGI_SIGNING_KEY`, or `vgi.WithHttpSigningKey`) *and* the worker
  can issue grants (grant keys, or a `MintGrant` hook). Otherwise the protocol
  is absent, which a client sees through reflection. A per-process generated
  key never enables it: every ticket would die on restart.
- **Format.** `"vgia1." + base64url(0x01 || nonce || XChaCha20-Poly1305)`, keyed
  by `VGI_SIGNING_KEY`, AAD `"vgi.attach_ticket.v1\0" + principal`. The
  principal only, not the login domain, so a ticket sealed under a JWT login
  opens under that user's grant. A ticket carries no authority: it opens only
  for the same principal.
- **Redemption.** `catalog_attach` replaces a request whose options contain
  `vgi_attach_ticket` (any case) with the sealed catalog name, options and
  version specs before any catalog code runs, and before routing to a
  sub-catalog. Any other option beside it is `invalid_request`; a ticket that
  does not open is `attach_ticket_invalid`; one outside its lifetime is
  `attach_ticket_expired`.
- **Lifetime.** The grant maximum (`VGI_RPC_GRANT_MAX_TTL_SECONDS` / the grant
  keys' max TTL); `ttl_seconds` 0 asks for all of it. No maximum means no
  expiry (`expires_at` is `+Inf`).
- **Reserved name.** Declaring an attach option named `vgi_attach_ticket` (any
  case) stops the worker at startup.
- Rotating `VGI_SIGNING_KEY` invalidates every ticket.

`vgi.MintAttachTicket` and `vgi.OpenAttachTicket` expose the format. The spec
is vgi-python's `docs/protocol/vgi-attach-tickets.md`;
`vgi/testdata/attach_ticket_vectors.json` pins it byte for byte. The example
worker serves the cross-SDK `ticket_probe` fixture catalog
(`examples/ticket_probe`), and hosts the protocol over HTTP when both
`VGI_SIGNING_KEY` and `VGI_RPC_GRANT_KEYS` are set. Its test bearers
`vgi-test-alice` / `vgi-test-bob` count as fresh logins, so they can call
`issue_grant`.

## Orchard hosted mode

`VGI_ORCHARD_HOSTED=1` runs the worker as an Orchard *Field Worker*. The hosted
base image sets it; you do not set it per deployment, and the worker's code
does not change. Callers present a *Pass*: a short-lived
[RFC 9068](https://www.rfc-editor.org/rfc/rfc9068) JWT access token issued by
the Orchard Front Desk for one canonical Desk Address. The worker verifies
every Pass locally and accepts no other credential. The full design is in the
extension repository's `docs/location-delegation.md`.

```bash
VGI_ORCHARD_HOSTED=1 \
VGI_JWT_ISSUER=https://auth.queryfarm.cloud \
VGI_JWT_AUDIENCE=https://desk.queryfarm.cloud/d/dep_123 \
VGI_JWT_JWKS_URI=https://auth.queryfarm.cloud/.well-known/jwks.json \
VGI_SIGNING_KEY=... \
./my-worker --http
```

**Startup fails closed.** `RunHttp` prints the reason to stderr and exits with
status 1 unless all three of `VGI_JWT_ISSUER`, `VGI_JWT_AUDIENCE` and
`VGI_JWT_JWKS_URI` are set. Unset and empty are both errors. Each takes
exactly one value: a value containing a comma is refused. `VGI_SIGNING_KEY`
(or `WithHttpSigningKey`) must be configured with at least 32 bytes, because a
key minted per process breaks every attached session when a machine restarts.
The worker also refuses to start when any other way in is configured:

- `VGI_BEARER_TOKENS`;
- sealed-grant keys (`VGI_RPC_GRANT_KEYS`, `--grant-key` or `WithGrantKeys`);
- a `WithIdentity` `ResolveToken` or `MintGrant` hook;
- `VGI_OAUTH_RESOURCE`, `SetOAuthResourceMetadata` or `SetOAuthPkce`;
- `VGI_PROXY_PROOF_MODE` other than `off`, or Iroh peer identity
  (`SetIrohBridge`);
- an authenticator passed to `SetAuthenticate`;
- any transport but HTTP: `RunStdio`, `RunUnix`, `RunTcp` and
  `RunIrohTcpUpstream` carry no Pass;
- a `VGI_ORCHARD_HOSTED` value other than `1`/`0`/`true`/`false`/`yes`/`no`/`on`/`off`.

**Verification:**

- algorithm `ES256` only (`VGI_JWT_ALGORITHMS` overrides; `none` and `HS*`
  are always refused);
- JOSE header `typ` must be `at+jwt` (case-insensitive, `application/` prefix
  optional);
- `iss` must match exactly, and `aud` must name exactly one value, matched
  exactly;
- `exp` is required, and `exp` / `nbf` are checked with 60 s of clock skew;
- the JWKS is cached for at most 10 minutes, or less if its
  `Cache-Control: max-age` is shorter. When that time is up the keys are
  discarded. If the re-fetch fails, requests get a 503 with `Retry-After` until
  it succeeds; stale keys are never used;
- a Pass with an unknown `kid` triggers a JWKS re-fetch at most once every 60
  seconds. Between re-fetches it is simply rejected.

**Every request needs a Pass**, except `HEAD /health` (the Front Desk's
liveness probe) and CORS preflights, which browsers send without credentials.
That includes `GET /health`, `OPTIONS /health`, the landing and describe pages
and unknown paths. A request without a valid Pass gets:

```text
HTTP/1.1 401 Unauthorized
WWW-Authenticate: Bearer error="invalid_token"
VGI-Auth-Reason: missing_credential | invalid_credential | expired_credential
VGI-Supported-Encodings: ...        (and the other VGI capability headers)
```

There is no `resource_metadata` in the challenge. Authentication runs before
any of the request body is read, size-checked or decompressed. The request
cap (`VGI_RPC_MAX_REQUEST_BYTES`) defaults to 32 MiB in hosted mode, advertised
and enforced. CORS is open
(`Access-Control-Allow-Origin: *`), because the only credential is the bearer
Pass. The `Authorization` header is never logged, at any log level.

**Function code sees the Pass's claims** through `ProcessParams.Auth` (and
`BindParams.Auth`), with their JSON types: `email_verified` is a `bool` and
`exp` an `int64`. `Auth.Principal` is `sub` and `Auth.Domain` is `"orchard"`.

| Claim | Meaning |
|-------|---------|
| `sub` | Users: the WorkOS user id. Workloads: an opaque Registry id |
| `kind` | `user` or `workload` |
| `email`, `email_verified` | Users only |
| `name` | The user's name, or the name an admin gave the Workload |
| `org_id`, `org_name` | The workspace that owns the deployment |
| `federated_iss`, `federated_sub` | Workloads signed in through a Trust Rule only |
| `client_id`, `iat`, `nbf`, `exp`, `jti` | Standard token claims |

A valid Pass means "a member, or a Workload, of the workspace that owns this
deployment". Anything finer is the worker's own decision. Code that authorizes
by `sub` or `name` must also check `kind`, because a Workload's id and name
could look like a user's.

The example worker registers `pass_claims(x BIGINT) -> VARCHAR`
(`examples/scalar/pass_claims.go`) in hosted mode only; it returns the
verified claims as JSON and is the hosted-mode conformance fixture.

## Large values (protocol 3.4)

Over HTTP a worker with a blob vendor (`VGI_BLOB_VENDOR_URL`) or direct object storage (below) accepts
**argument references**: the extension uploads a large argument once, through
the worker's upload grant, and every request of that bind carries a small
sealed reference (`BindRequest.arguments_location`) instead of the value.
The SDK resolves it at each request's entry, through vgi-rpc's object cache
(one fetch per process per object), so functions see their arguments exactly
as before. The worker advertises the capability with `VGI-Arguments-Ref-Bytes`
(default 4 MiB, set with `VGI_ARGUMENTS_REF_BYTES`); an argument object that
storage has since deleted (after about a day) fails a prepared statement with
"this prepared statement's large argument has expired; prepare it again".

A stream's init request rides its continuation tokens as one vgi-rpc
`StateRef`: inline when small, stored once in the vendor when large
(`VGI_RPC_STATE_REF_INLINE_BYTES`, default 16 KiB). HTTP streams live up to
6 hours, and a cursor over the turn budget is refused (`cursor_too_large`).

### Direct object storage (S3, GCS)

A self-hosted worker can keep these large values in the operator's own bucket
instead of the blob vendor (direct-storage contract v1). Link the backends
into the worker's main package:

```go
import _ "github.com/Query-farm/vgi-go/vgi/storage/objectstore/all" // or .../objectstore/s3, .../objectstore/gcs
```

Then configure them through the environment:

```sh
VGI_STORAGE_S3_BUCKET=my-bucket            # selects the S3 backend
VGI_STORAGE_S3_ENDPOINT=http://minio:9000  # unset for AWS
VGI_STORAGE_S3_ACCESS_KEY_ID=... VGI_STORAGE_S3_SECRET_ACCESS_KEY=...  # or the AWS default chain
VGI_STORAGE_ALLOW_PLAIN_HTTP=1             # required for an http:// endpoint or public endpoint
```

`VGI_STORAGE_BACKEND` (`vendor`, `s3`, `gcs` or `none`) chooses explicitly.
Unset, the worker infers the backend from whichever of `VGI_BLOB_VENDOR_URL`,
`VGI_STORAGE_S3_BUCKET` or `VGI_STORAGE_GCS_BUCKET` is set. When more than one
is set, it refuses to start.

A worker selected for a backend it was not built with also refuses to start,
and the error names the import to add. The full variable table (prefix, region,
path style, public endpoint, checksum mode, session token, URL TTL, startup
check) is in vgi-rpc-go's API docs under "Direct object storage".

Key layout:
- `<prefix>rpc/` holds results, upload grants, StateRef and argument objects.
  Add a lifecycle rule expiring it after 1 day.
- `<prefix>fs/` holds function storage. Add a lifecycle rule expiring it after
  2 days.

These are the vendor's lifetimes. Function storage (`VGI_STORAGE_EXTERNALIZE`)
uses the bucket's `fs/` area. Its deletes are best effort: the DELETE is issued
and failures are ignored, with the lifecycle rule as the backstop.

Other behaviour:
- **Plain http:** an `http://` endpoint or public endpoint refuses to start
  unless `VGI_STORAGE_ALLOW_PLAIN_HTTP=1` is set. The extension needs
  `vgi_storage_allow_plain_http` as well.
- **Public endpoint:** the worker must also be able to reach
  `VGI_STORAGE_S3_PUBLIC_ENDPOINT`, because request-upload pointers are fetched
  by URL. Argument references and StateRefs go by object id through the
  internal endpoint.
- **Session tokens:** an explicit `VGI_STORAGE_S3_SESSION_TOKEN` should come
  with `VGI_STORAGE_S3_SESSION_EXPIRES` (RFC 3339 or epoch seconds), so URL
  lifetimes are capped at the session. Without it the worker logs a startup
  warning.
- **CHECKSUM=none:** with `VGI_STORAGE_S3_CHECKSUM=none`, the worker advertises
  no upload grants or argument references, but it still externalizes results.
- **Startup check:** `VGI_STORAGE_GCS_VERIFY=1` checks the GCS bucket at
  startup, as `VGI_STORAGE_S3_VERIFY=1` does for S3.

## Examples

The `cmd/vgi-example-worker` binary registers every example function via
`examples/all.RegisterAll(w)`. Browse:

- `examples/scalar/` — 20+ scalar examples (typed + classic)
- `examples/table/` — 40+ table generators (partitioned, paged, etc.)
- `examples/table_in_out/` — transform / buffering / aggregation patterns
- `examples/aggregate/` — cumulative aggregates
- `examples/schema_reconcile/`, `examples/versioned_tables/` — catalog + write paths
- `examples/writable_tx/` — writable `CatalogTable`, per-ATTACH transactions,
  transaction hooks, secret ATTACH options (`cmd/vgi-example-writable-tx-worker`)

## Build & test

```bash
make build              # build all example worker binaries
make fmt                # gofmt
make vet                # go vet
make lint               # golangci-lint (requires golangci-lint in PATH)
make test               # full integration suite over stdio (requires $VGI_DIR)
make test-http          # full suite over HTTP transport
make test-all           # both transports
make test-single TEST=test/sql/integration/scalar/add_values.test
go test ./...           # pure Go unit tests
```

Integration tests live in the DuckDB VGI extension repo, located by `VGI_DIR`
(default: the sibling checkout `../vgi`; e.g. `make test VGI_DIR=/path/to/vgi`),
and use the DuckDB sqllogictest format.

See [Iroh operations](docs/iroh.md) for bridge-ready raw and HTTP workers.

## Repo layout

```
vgi/                            # SDK package
examples/scalar/                # scalar example functions
examples/table/                 # table example functions
examples/table_in_out/          # table-in-out + buffering examples
examples/aggregate/             # aggregate examples
examples/schema_reconcile/      # catalog-handlers fixture
examples/twin_catalogs/         # two catalogs, one worker, colliding names
examples/all/                   # RegisterAll(w) helper
cmd/vgi-example-worker/         # fixture worker (used by integration tests)
cmd/vgi-example-versioned-worker/
cmd/vgi-example-versioned-tables-worker/
cmd/vgi-example-attach-options-worker/
```

## License

Copyright 2025, 2026 Query Farm LLC.

Licensed under the **Query Farm Source-Available License, Version 1.0** — see
[`LICENSE`](./LICENSE) for the full terms. In brief, you may use, modify, and
redistribute the software freely for non-production use, and for production use
except where it would constitute a Competing Offering or a Commercial
Marketplace as defined in the license. Each version converts to the Apache
License, Version 2.0 on the tenth anniversary of its public release.

For uses not permitted under this license, contact
[hello@query.farm](mailto:hello@query.farm) for a commercial license.
