# Durable targets and durable execution

tarshare uses one store architecture for both single-process and cluster runs:
a DuckDB database served over NNG by the `ducknng` extension, reached by
clients through `Rducknng`. A store given by `path` starts the same server
inside the client process on an `inproc://` URL, so local and remote stores
speak the same protocol.

## Model

The central record is a **call** (a durable promise keyed by computation
identity). Its key is the computation key from `R/identity.R` for
`tarshare_run()` and `tar_shared()`, or a key derived from handler and input
(or an explicit `id`) for a task call.

A key is in one of two states:

- **open**: it may hold a lease and step records;
- **published**: it has a result, and no lease or step records.

Collection deletes unpinned published results, returning those keys to open.

Three rules carry the design:

1. **Put-if-absent decides.** The first step record wins and the first
   published result wins; every later writer receives the winner. Correctness
   rests on this alone.
2. **The lease only avoids duplicate work.** It is single-flight, bound to the
   holder's connection, and dropped when that connection closes. Starting a
   step (`step_begin`) requires the lease; a cancelled call cannot record steps
   or publish, and a key that is already published rejects late `step_record`
   writes.
3. **Readers pin.** Every lookup that finds a published result pins it for the
   reader's owner in the same transaction, and collection removes only what no
   owner pins or active connection holds. Collection requires no quiet period.

A step is a side effect whose self-contained R value is recorded. Because R
cannot suspend and resume a call frame, resuming a key re-runs the command and
replays each recorded step from the store. A crash between an effect and its
record repeats the effect: effects happen at least once, recorded values
exactly once.

## Verbs

Each verb is a SQL method registered with `ducknng` as `tarshare_<verb>` in
`tarshare_verbs()` (`R/server.R`). Each method runs in one transaction and
binds the request JSON as `$1` (`@field` reads one JSON field) and an optional
raw body as `$2`. An `error()` in any statement rolls back the verb. The
`query` method family is unregistered, so clients cannot execute arbitrary SQL.

| Verb | Effect |
|---|---|
| `claim` | Published: pin and return the result. Open and unleased: take the lease. Otherwise: busy |
| `lookup` | Published: pin and return the result without taking a lease |
| `abandon` | Drop this connection's lease on a key after a failed run |
| `step_begin` | Lease holder only. Return the recorded step object, or nothing |
| `step_record` | Reject cancelled or already-published keys; put-if-absent on a committed object; return the winner |
| `have` | Hold an existing object for this connection |
| `put`, `put_end`, `put_hold` | Stage one raw-byte chunk; verify contiguous `0..chunks-1` chunks and SHA-256 against the object ID and commit; hold it for this connection |
| `stat`, `get` | Chunk count of an object; one chunk returned as raw bytes |
| `publish` | Reject cancelled calls; put-if-absent on a committed object; pin; mark call completed and drop lease and step records |
| `retain`, `release`, `references` | Add, drop and list owner pins |
| `spawn` | Queue a call with its committed input and pin it for the spawner |
| `take` | Lease the oldest queued call matching the worker's handlers and increment `attempts` |
| `fail` | Lease holder only. Record the error, re-queue or mark `failed`, drop steps on terminal failure and drop lease |
| `cancel` | Mark a queued call `cancelled` and drop its lease and step records |
| `call_state`, `calls` | State and result of one call, or all calls |
| `collect_index`, `collect_objects`, `collect_files` | Garbage collection, one database per verb |

`ducknng_request_subject()` supplies the caller's `pipe_id` inside each verb.
A pipe-close hook deletes that pipe's leases, staged chunks and holds, marks
calls that exhausted `max_attempts` as `failed`, and deletes their steps.
Timer hooks run the three collection verbs periodically. Server startup clears
the connection-scoped tables `leases`, `staged` and `holds`.

`tarshare_await()` polls `call_state`, and `tarshare_run()` polls `claim`
while a key is busy.

## Execution

Workers pull. A worker is any R process that connects, takes a call and runs
it; `tar_make()` acts as a worker for its own targets. The server runs no R
code and supervises no worker processes; external schedulers, `systemd`, or
worker pools manage worker count and restarts.

## Storage

The server separates the index from object bytes:

- **The index** (`tarshare.duckdb`) holds `results`, `pins`, `steps`, `calls`,
  and the connection-scoped tables `leases`, `staged` and `holds` (recreated
  empty at server start).
- **The objects** live in `objects(chunk, hash, seq, bytes)`, either in
  `tarshare.duckdb` or in a [DuckLake](https://ducklake.select/) backed by a
  directory or an object store (`s3://`).

An object is a byte stream in chunks of at most 8 MiB, sent as raw bytes in
`put` requests and returned as raw bytes in `get` replies. Its ID is the
SHA-256 of the concatenated hexadecimal SHA-256 digests of its chunks, verified
by the server in `put_end` before committing. A value is serialized into one
object; a file bundle is the serialized record followed by the bytes of its
files. Clients unpack each object once into a mirror directory and verify its
contents there; mirrored file paths canonicalize by object ID in `R/identity.R`
so downstream `tar_shared()` keys are independent of mirror location.

Because a DuckDB transaction writes to one database at a time, cross-database
verbs order writes safely: `put_end` commits the object, `put_hold` holds it in
the index for the uploading connection, and only then may `publish`,
`step_record` or `spawn` reference it. Collection deletes index rows before
unreferenced objects (`collect_index`, `collect_objects`, `collect_files`). A
crash between steps leaves at most an unreferenced object that the next
collection reclaims.

In DuckLake mode, `data_inlining_row_limit` is set to `0` so object bytes go to
Parquet data files rather than the catalog, `put_end` commits with
`MERGE INTO ... WHEN NOT MATCHED THEN INSERT`, and `collect_files` expires old
snapshots and deletes orphaned Parquet files.

## Specification

`design/spec/TarshareStore.tla` models the core verbs under crashes, dropped
connections, server restarts and concurrent garbage collection. Run it with
`TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh`.

| Property | Meaning |
|---|---|
| `ActionsHaveObjects` | A published key always has a committed object |
| `PinsHold` | Nothing pinned is collected |
| `FetchSafe` | A reader sent to download an object finds it |
| `OneResult` | Every pinned consumer of a key delivers the same result |
| `LeaseOnLiveConnection` | A lease belongs to a live connection |
| `SingleFlight` | A key is recomputed only after a lease drop or collection |
| `OpenOrPublished` | A published key has no lease and no step records |
| `StepAgreement` | A step record never changes under the lease holder |
| `EffectOnce` | A step effect repeats only after a lease drop before recording or after collection |
| `Completes` | Every non-crashing worker returns a result |
| `AwaitersServed` | An awaiter whose key stays published fetches it |

`inst/tinytest/test-properties.R` exercises these safety properties against a
served store with child processes killed at chosen points.

## ducknng primitives

| Primitive | Function |
|---|---|
| Transactional SQL RPC methods | `ducknng_register_sql_method()`, `ducknng_unregister_family()` |
| Per-method frame limits | `ducknng_set_method_limits()` |
| Caller pipe identity | `ducknng_request_subject()`, `ducknng_list_pipes()` |
| Pipe-close cleanup hook | `ducknng_register_pipe_close_hook()` |
| Periodic collection hook | `ducknng_register_timer_hook()` |
| TLS, mutual TLS and peer allowlists | `ducknng_tls_config_from_files()`, `ducknng_set_tls_peer_allowlist()` |

## Trade-offs and operational notes

- **Upload write amplification.** `put` stages 8 MiB chunks in the file-backed
  `staged` table and `put_end` copies them into `objects` (or `lake.objects`),
  writing object bytes twice on disk. Chunks are indexed by single-column key
  `chunk` (`hash || '/' || seq`) for direct point lookups in `get`.
- **Small objects in DuckLake.** Each commit into DuckLake creates a Parquet
  file and snapshot; collection expires snapshots and removes obsolete files.
- **Hung or hard-crashed holders.** Leases are connection-bound without
  application-level heartbeats or lease timers, so a stuck process keeps its
  lease until killed (or cancelled via `tarshare_cancel()` for task calls), and
  a host that loses power without closing TCP holds its lease until OS socket
  teardown or server restart.
- **Local `format = "file"` targets.** With `repository = "local"`, `targets`
  stores mirror path strings, so workers of one pipeline need a shared mirror
  path; with `repository = tarshare_repository(store)` (or another remote
  repository), `targets` transfers file outputs across hosts.
- **Host database lifetime.** Stopping a server with `tarshare_stop()` detaches
  the store and lake files immediately while leaving the in-memory host
  database open for the lifetime of the process.
- **Trust boundary.** Mutual TLS (`tls$ca`) and peer allowlists (`tls$peers`)
  authenticate clients at the TLS handshake, but any admitted writer can
  publish R values that readers `unserialize()`.

## Lineage

The call model and replay follow Absurd and Resonate. Content-addressed
computation keys and owner-based retention follow `targets` and Nextflow's
global cache.
