# Durable targets with durable execution

tarshare absorbs CanardAbsurd. There is one shape: a server owns all state and
clients connect to it. The server is a DuckDB database with ducknng as its only
front door; clients reach it through Rducknng. A process that serves and
connects in its own address space uses the same verbs over `inproc://`, so a
laptop and a cluster run the same protocol.

## Model

One record, the **call**, in the sense of a Resonate durable promise. Its key
is the computation key from `identity.R` for a shared target, or a key the
caller chooses for a task.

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
   lease may finish and publish; it cannot start a step.
3. **Readers pin.** A lookup that finds a result pins it for the reader's
   owner in the same statement, and collection removes only what no owner
   pins. Collection needs no quiet period.

A step is a side effect whose value is recorded. R cannot suspend a function,
so resuming a call runs its body again and each recorded step returns its
value instead of running. A crash between an effect and its record repeats the
effect: effects happen at least once, records exactly once.

## Verbs

Each verb is one SQL statement registered as a ducknng method. Arbitrary SQL
is not registered.

| Verb | Effect |
|---|---|
| `claim` | Published: pin and return the result. Open and unleased: take the lease. Otherwise: busy |
| `await` | Published: pin and return the result. Otherwise: not yet. Never takes the lease |
| `step_begin` | Lease holder only. Return the recorded value, or permission to run the step |
| `step_record` | Put-if-absent; return the winning value |
| `have`, `put`, `get` | Content-addressed bytes: test, upload in chunks and commit after verification, download |
| `publish` | Put-if-absent on a committed object; pin; close the call (its lease and step records go) |
| `release` | Drop an owner's pins |
| `spawn` | Record a call's input on a queue, for a worker to claim |

`ducknng_request_subject()` gives each verb the caller's pipe and verified
identity. A pipe-close hook drops that pipe's leases and unfinished uploads. A
timer hook collects and wakes sleeping calls. A server that starts clears
every lease.

## Execution

Workers pull. A worker is any R process that connects, claims a call and runs
it; `tar_make()` is a worker for its own targets. The server runs no R, so it
needs no R handlers and no supervision of R processes: whatever starts workers
(a scheduler array, systemd, mirai daemons) keeps their number.

Server-invoked handlers through Rducks stay possible as one more kind of
worker. A probe on DuckDB R 2.0.1 showed a ducknng method calling an Rducks UDF
under the `ipc` plan in 0.02 s, failing under the in-process plan, and a
killed `ipc` worker not being replaced. They are not part of the core.

## Storage

The server holds two databases with different jobs:

- **The index** is a DuckDB file on the server's local disk: keys, step
  records, pins, queues. It is small, needs primary keys for put-if-absent,
  and changes on every verb. Leases live in memory, so a restart clears them.
- **The objects** are a table `objects(hash, seq, bytes)` whose location is
  the operator's choice: the same DuckDB file, or a
  [DuckLake](https://ducklake.select/) whose Parquet files sit on a local
  path or in a bucket. The verbs `have`, `put` and `get` are the same SQL in
  both.

A DuckDB transaction writes to one database, so an object and the key that
names it cannot commit together when they are in different databases. The
server orders the writes instead, which is the order the specification already
uses: an object is committed before a key may name it, and a key is removed
before its object is. A crash between the two leaves an unnamed object, which
the next collection removes. The service that writes is serial.

Probe, DuckDB 1.5.6 with the `ducklake` and `httpfs` extensions against a
local MinIO: a 1 GiB object in 8 MiB chunks was written to `s3://` in 5.4 s and
read back in 2.0 s (3.4 s and 0.3 s on local disk; 4.2 s for a plain DuckDB
table). Delete, `ducklake_expire_snapshots()` and
`ducklake_cleanup_old_files()` removed the Parquet file. DuckLake rejects
`PRIMARY KEY`, refuses a transaction that also writes another database,
including its own catalog file, and cannot keep its catalog file in a bucket.
Small inserts stay inline in the catalog unless
`data_inlining_row_limit` is 0 for the table.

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

## ducknng primitives

| Primitive | State |
|---|---|
| Fixed verb: a registered method runs one SQL statement | `ducknng_register_sql_method()`, `ducknng_unregister_family()` |
| Caller's pipe and identity in SQL | `ducknng_request_subject()` |
| SQL when an admitted pipe closes | `ducknng_register_pipe_close_hook()` |
| SQL every N ms | `ducknng_register_timer_hook()` |
| Change notification, so clients subscribe instead of polling | Later |

## Names

Every exported function carries the `tarshare_` prefix, except the target
factories `tar_shared()` and `tar_shared_raw()`, which keep the `tar_` prefix
that target factories share across the targets ecosystem.

| Now | Becomes |
|---|---|
| `shared_serve()`, `ca_serve()` | `tarshare_serve()` |
| `shared_cache()`, `ca_open()`, `ca_connect()` | `tarshare_connect()` |
| `ca_close()` | `tarshare_disconnect()` |
| `shared_run()` | `tarshare_run()` |
| `ca_step()`, `ca_sleep()` | `tarshare_step()`, `tarshare_sleep()` |
| `ca_spawn()`, `ca_result()`, `ca_cancel()`, `ca_tasks()`, `ca_inspect()` | `tarshare_spawn()`, `tarshare_await()`, `tarshare_cancel()`, `tarshare_calls()` |
| `ca_work()` | `tarshare_worker()` |
| `shared_context()`, `shared_file()`, `shared_file_vector()`, `shared_path()` | `tarshare_context()`, `tarshare_file()`, `tarshare_file_vector()`, `tarshare_path()` |
| `shared_owner()`, `shared_retain()`, `shared_release()`, `shared_references()` | `tarshare_owner()`, `tarshare_retain()`, `tarshare_release()`, `tarshare_references()` |
| `shared_repository()`, `shared_cas_*()` | `tarshare_repository()` |
| `shared_gc()`, `ca_coordinator_*()`, `ca_claim()`, `ca_complete()`, `ca_fail()`, `ca_heartbeat()`, `ca_run()`, `ca_process()`, `ca_runtime()` | Removed: the server collects on a timer, and the verbs are internal |
| `tar_shared()`, `tar_shared_raw()` | Unchanged |

## Phases

| Phase | Work | Done when |
|---|---|---|
| 1 | Rducknng builds on Windows and bundles ducknng with the hooks | r-universe builds it on Linux, macOS and Windows |
| 2 | Server: schema and verbs as SQL methods; client over Rducknng; the directory cache, `serve.R`, `remote.R` and the nanonext code go | The tarshare tests pass against a served store and against `inproc://` |
| 3 | Steps, spawn, await, workers, sleep; CanardAbsurd's tests ported | Its tinytest and s7contract laws pass inside tarshare |
| 4 | Join with `targets` | Kill `tar_make()` mid-target; the next `tar_make()`, from any project, resumes at the recorded step |
| 5 | Archive CanardAbsurd: final README pointing here, remove it from the r-universe catalog, archive the repository; delete ducknng's `examples/durable_workflows` | |
| Later | Index in PostgreSQL, change notification, presigned transfer, planner support in ducknng | Not blocking |

## Risks

- **Object size.** A 1 GiB object is measured; tens of gigabytes are not.
- **Many small objects.** Each `put` into a DuckLake writes a Parquet file and
  a snapshot. The server must compact and expire on its timer, and the cost
  for thousands of small results is not measured.
- **Two schedulers.** `targets` waits on a call and the worker owns retries, so
  the two never retry the same work.
- **A hung worker keeps its lease** while its connection lives. A call timeout
  enforced by the timer hook covers it.
- **File results reach `targets` as paths** in the client's mirror, so workers
  of one pipeline must use the same mirror path.

## Lineage

The call model and replay come from Absurd and Resonate through CanardAbsurd.
The cache identity and retention come from tarshare and Nextflow's global
cache.
