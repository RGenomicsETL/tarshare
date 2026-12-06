# Durable targets with durable execution

tarshare absorbs CanardAbsurd. There is one shape: a server owns all state and
clients connect to it. The server is a DuckDB database with ducknng as its only
front door; clients reach it through Rducknng. A store given by a path runs
the same server inside the client process on an `inproc://` URL, so a laptop
and a cluster run the same protocol.

## Model

One record, the **call**, in the sense of a Resonate durable promise. Its key
is the computation key from `identity.R` for `tarshare_run()` and
`tar_shared()`, or a key from the handler and input, or a chosen `id`, for a
task call.

A key is in one of two states:

- **open**: it may have a lease and step records;
- **published**: it has a result, and no lease and no step records.

Collection returns an unpinned published key to open.

Three rules carry the design:

1. **Put-if-absent decides.** The first step record wins and the first
   published result wins; every later writer is handed the winner. Correctness
   rests on this alone.
2. **The lease only saves work.** It is single-flight, bound to the holder's
   connection, and gone when that connection closes. A client that lost its
   lease may finish and publish; it cannot start a step. A cancelled call can
   do neither.
3. **Readers pin.** A lookup that finds a result pins it for the reader's
   owner in the same transaction, and collection removes only what no owner
   pins or holds. Collection needs no quiet period.

A step is a side effect whose value is recorded. R cannot suspend a function,
so resuming a call runs its body again and each recorded step returns its
value instead of running. A crash between an effect and its record repeats the
effect: effects happen at least once, records exactly once.

## Verbs

Each verb is a SQL method registered with ducknng as `tarshare_<verb>`, built
by `tarshare_verbs()` in `R/server.R`. A method may hold several statements;
ducknng runs them in one transaction, and an `error()` in any of them rolls
the whole verb back. The request is one JSON parameter. The `query` family is
unregistered, so a client can run nothing else.

| Verb | Effect |
|---|---|
| `claim` | Published: pin and return the result. Open and unleased: take the lease. Otherwise: busy |
| `lookup` | Published: pin and return the result. Never takes the lease |
| `abandon` | Drop this connection's lease on a key after the command failed |
| `step_begin` | Lease holder only. Return the recorded object, or nothing |
| `step_record` | Put-if-absent on a committed object; return the winner |
| `have` | Hold an object for this connection if the store has it |
| `put`, `put_end`, `put_hold` | Upload one chunk; verify the chunks against the object ID and commit the object; hold it for this connection |
| `stat`, `get` | Number of chunks of an object; one chunk, base64 encoded |
| `publish` | Put-if-absent on a committed object; pin; close the call (its lease and step records go) |
| `retain`, `release`, `references` | Add, drop and list pins |
| `spawn` | Queue a call with its committed input; pin it for the spawner |
| `take` | Lease the oldest queued call with a known handler and count the attempt |
| `fail` | Lease holder only. Record the error; queue the call again or mark it failed |
| `cancel` | Mark a queued call cancelled; drop its lease and step records |
| `call_state`, `calls` | One call's state and result; every call |
| `collect_index`, `collect_objects`, `collect_files` | Collection, one database each |

`ducknng_request_subject()` gives each verb the caller's pipe. A pipe-close
hook drops that pipe's leases, uploads and holds, and counts an attempt
against a call whose worker it was. Timer hooks run the three collection
verbs. A server that starts clears every lease, upload and hold.

Await is a client loop over `call_state`, and `tarshare_run()` waits for a
busy key by claiming again: ducknng has no change notification yet.

## Execution

Workers pull. A worker is any R process that connects, takes a call and runs
it; `tar_make()` is a worker for its own targets. The server runs no R, so it
needs no R handlers and no supervision of R processes: whatever starts workers
(a scheduler array, systemd, mirai daemons) keeps their number.

Server-invoked handlers through Rducks stay possible as one more kind of
worker. A probe on DuckDB R 2.0.1 showed a ducknng method calling an Rducks UDF
under the `ipc` plan in 0.02 s, failing under the in-process plan, and a
killed `ipc` worker not being replaced. They are not part of the core.

## Storage

The server holds two databases with different jobs:

- **The index** is the DuckDB file `tarshare.duckdb` in the store
  directory: `results`, `pins`, `steps`, `calls`, and the connection-bound
  tables `leases`, `staged` and `holds`, which are recreated empty at start.
  It is small, needs primary keys for put-if-absent, and changes on every
  verb.
- **The objects** are a table `objects(chunk, hash, seq, bytes)` whose location is
  the operator's choice: the same DuckDB file, or a
  [DuckLake](https://ducklake.select/) whose Parquet files sit on a local
  path or in a bucket.

An object is a byte stream in chunks of at most 512 KiB. Its ID is the
SHA-256 of the concatenated hexadecimal SHA-256 of its chunks, which the
server recomputes before it commits. A value is serialized into one object;
a file bundle is the serialized record followed by the bytes of its files.
Clients unpack an object into a mirror directory once and check it there.

A DuckDB transaction writes to one database, so an object and the key that
names it cannot commit together when they are in different databases. The
verbs order the writes instead, which is the order the specification already
uses: `put_end` commits the object to its database, `put_hold` then holds it
in the index for the uploading connection, and only then may `publish`,
`step_record` or `spawn` name it. Collection deletes index rows before it
deletes the objects nobody names or holds. A crash between the two leaves an
unnamed object, which the next collection removes. The service is serial.

Probe, DuckDB 1.5.6 with the `ducklake` and `httpfs` extensions against a
local MinIO: a 1 GiB object in 8 MiB chunks was written to `s3://` in 5.4 s and
read back in 2.0 s (3.4 s and 0.3 s on local disk; 4.2 s for a plain DuckDB
table). Delete, `ducklake_expire_snapshots()` and
`ducklake_cleanup_old_files()` removed the Parquet file; `collect_files` runs
both. DuckLake rejects `PRIMARY KEY`, refuses a transaction that also writes
another database, including its own catalog file, and cannot keep its catalog
file in a bucket. Small inserts stay inline in the catalog unless
`data_inlining_row_limit` is 0, which the server sets.

Put-if-absent does not need a primary key. In a DuckLake,
`MERGE INTO ... WHEN NOT MATCHED THEN INSERT` keeps the first row, and when two
processes race on one key through a shared catalog, one commit fails and one
row remains. `INSERT ... ON CONFLICT` and `INSERT OR IGNORE` need a constraint
and are refused. The index stays a plain DuckDB file all the same: each write
to a DuckLake table is a snapshot, and the index changes on every verb.

The DuckLake catalog can be a DuckDB file, a SQLite file, or a DuckDB served
over Quack: `ATTACH 'ducklake:quack:host:port'` worked from two client
processes, with the Parquet written by the client. ducknng cannot be a
catalog, because DuckLake needs an attachable database and the C extension API
cannot register one. A server whose index must survive the loss of its disk
puts the catalog and the index in PostgreSQL; that is later work.

## Specification

`design/spec/TarshareStore.tla` models the verbs above with crashes, dropped
connections, server restarts and collection running at any time. Run it with
`TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh`.

| Property | Meaning |
|---|---|
| `ActionsHaveObjects` | A published key always has complete bytes behind it |
| `PinsHold` | Nothing pinned is collected |
| `FetchSafe` | A reader sent to download an object finds it |
| `OneResult` | Every consumer of a key holding a pin delivered the same result |
| `LeaseOnLiveConnection` | A lease belongs to a live connection |
| `SingleFlight` | A key is computed again only after a lease was lost or its result collected |
| `OpenOrPublished` | A published key has no lease and no step records |
| `StepAgreement` | A step record never changes under the lease holder |
| `EffectOnce` | A step's effect repeats only after a lease was lost before the record, or after collection |
| `Completes` | Every worker that does not crash returns a result |
| `AwaitersServed` | An awaiter whose key stays published fetches it |

TLC 1.8.0 finds no error in two configurations, each with two keys, two
possible values, one connection drop or restart and one collection:

| Configuration | Distinct states |
|---|---|
| `TarshareStore.cfg`: three workers | 16,670,168 |
| `TarshareAwait.cfg`: two workers and one awaiter | 1,573,308 |

`check.sh` also seeds seven bugs and confirms that each is caught:

| Seeded bug | Caught by |
|---|---|
| A hit that does not pin | `FetchSafe` |
| Publication that overwrites | `OneResult` |
| Publication without the committed-object check | `ActionsHaveObjects` |
| A crashed client keeping its lease | `Completes` |
| A step record that overwrites | `StepAgreement` |
| A recorded step run again instead of replayed | `EffectOnce` |
| A step started without the lease | `EffectOnce` |

The model is at the level of verbs: bytes, chunking, hashing, sleeping calls
and queues are outside it.

`inst/tinytest/test-properties.R` checks each safety property against a
served store with client processes that are killed at chosen points; the
task, restart and retention tests cover the rest.

## ducknng primitives

| Primitive | Use |
|---|---|
| A registered method runs fixed SQL in one transaction | `ducknng_register_sql_method()`, `ducknng_unregister_family()` |
| Caller's pipe in SQL | `ducknng_request_subject()`, `ducknng_list_pipes()` |
| SQL when an admitted pipe closes | `ducknng_register_pipe_close_hook()` |
| SQL every N ms | `ducknng_register_timer_hook()` |
| TLS from PEM files | `ducknng_tls_config_from_files()` |
| Change notification, so clients subscribe instead of polling | Not in ducknng |

## Names

Every exported function carries the `tarshare_` prefix, except the target
factories `tar_shared()` and `tar_shared_raw()`, which keep the `tar_` prefix
that target factories share across the targets ecosystem. Users of
CanardAbsurd and of tarshare 0.1 find their functions here:

| CanardAbsurd or tarshare 0.1 | tarshare |
|---|---|
| `shared_serve()`, `ca_serve()` | `tarshare_serve()`, `tarshare_stop()` |
| `shared_cache()`, `ca_open()`, `ca_connect()` | `tarshare_connect()` |
| `ca_close()` | `tarshare_disconnect()` |
| `shared_run()` | `tarshare_run()` |
| `ca_step()` | `tarshare_step()` |
| `ca_sleep()` | Not provided |
| `ca_spawn()`, `ca_result()`, `ca_cancel()`, `ca_tasks()`, `ca_inspect()` | `tarshare_spawn()`, `tarshare_await()`, `tarshare_cancel()`, `tarshare_calls()` |
| `ca_work()` | `tarshare_worker()` |
| `shared_context()`, `shared_file()`, `shared_file_vector()`, `shared_path()` | `tarshare_context()`, `tarshare_file()`, `tarshare_file_vector()`, `tarshare_path()` |
| `shared_owner()`, `shared_retain()`, `shared_release()`, `shared_references()` | `tarshare_owner()`, `tarshare_retain()`, `tarshare_release()`, `tarshare_references()` |
| `shared_repository()`, `shared_cas_*()` | `tarshare_repository()`, `tarshare_cas_*()` |
| `shared_gc()` | `tarshare_collect()`; the server also collects on a timer |
| `ca_coordinator_*()`, `ca_claim()`, `ca_complete()`, `ca_fail()`, `ca_heartbeat()`, `ca_run()`, `ca_process()`, `ca_runtime()` | Internal verbs |
| `tar_shared()`, `tar_shared_raw()` | Unchanged, with `store` |

## Status

| Work | State |
|---|---|
| Server: schema and verbs as SQL methods; client over Rducknng | Built. The tests run against a served store and against `inproc://` |
| Steps, spawn, await, workers, cancellation, attempts | Built. `ca_sleep()` is not |
| Join with `targets` | Built. A killed `tar_make()` resumes at the recorded step from any project |
| Objects in DuckLake on a directory or `s3://` | Built and tested against MinIO |
| Rducknng on Windows through r-universe | Outside this repository |
| Archive CanardAbsurd; delete ducknng's `examples/durable_workflows` | Not done |
| Index in PostgreSQL, change notification, presigned transfer | Later |

## Risks

- **Object size.** Objects travel as base64 inside the RPC payload, 512 KiB
  per request, about 14 ms per chunk on loopback. The 256 MiB test gated by
  `TARSHARE_TEST_LARGE` takes 36 s to compute and upload and 11 s to
  download into a second mirror. A chunk is found through the single-column
  primary key `chunk`; DuckDB does not use a composite key for the lookup,
  and a scan reads every stored byte. Tens of gigabytes are not measured.
- **Many small objects.** Each commit into a DuckLake writes a Parquet file
  and a snapshot. Collection expires snapshots and deletes old files; the cost
  for thousands of small results is not measured.
- **Two schedulers.** `targets` waits on a call and the worker owns retries, so
  the two never retry the same work.
- **A hung worker keeps its lease** while its connection lives. There is no
  call timeout; cancel the call or kill the worker.
- **File results reach `targets` as paths** in the client's mirror, so workers
  of one pipeline must use the same mirror path.
- **ducknng runtime sharing.** ducknng finds the runtime of a database by a
  handle address that a later database can reuse; a probe saw 1 of 300 new
  databases share an open database's runtime, and the test suite failed in 3
  of 8 runs with verbs running on the wrong database. `tarshare_host()` marks
  each runtime it opens and sets aside a database that sees a marker, and host
  databases are never closed. The defect belongs in ducknng; until it is
  fixed, other code that opens Rducknng databases in a tarshare process can
  still share a runtime with a tarshare host.
- **Clients are not authenticated.** TLS authenticates the server; anyone who
  reaches the port can publish, and reading a result deserializes it.

## Lineage

The call model and replay come from Absurd and Resonate through CanardAbsurd.
The key and retention come from tarshare and Nextflow's global cache.
