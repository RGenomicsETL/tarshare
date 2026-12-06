# Durable targets with durable execution

tarshare absorbs CanardAbsurd. One DuckDB process owns all state, ducknng is
its only front door, and Rducks runs R handlers in worker processes. A shared
cache directory without a server stays available for plain result reuse.

## Model

The single record is a **call**, in the sense of a Resonate durable promise:

| Column | Meaning |
|---|---|
| `key` | Computation key from `identity.R` for targets; a caller-chosen key for other tasks |
| `parent` | Key of the enclosing call; a step is a child call |
| `handler` | Registered handler name and the hash of its code |
| `state` | `pending`, `running`, `done`, `failed`, `cancelled` |
| `owner` | Pipe id or lease token of the current executor |
| `result` | Hash of the stored bytes, or an inline value |

A shared target is a call whose key is its computation key. A task is a call
without `targets`. A replayed step whose child call is `done` returns the
stored result; R cannot suspend a function, so resuming re-runs the handler
body and skips finished steps.

## Execution

The server invokes handlers. A handler is an R function registered as an
Rducks UDF under the `ipc` plan, so it runs in a worker R process and never in
the server's R session. A short handler runs inside the statement that
completes its call, and a crash rolls the call back to `pending`. A long
handler is claimed, committed, run and completed, under a lease bound to the
worker. External executors (a scheduler job, a remote host) claim calls over
ducknng and hold a lease with a token and a deadline.

Evidence, DuckDB R 2.0.1 on linux_amd64 with Rducks 0.1.2: a ducknng SQL
method that calls an Rducks UDF returns in 0.02 s under the `ipc` plan and
fails under the in-process plan while the server's R thread is idle. A killed
`ipc` worker is not replaced, so worker supervision is a requirement.

Detection and replacement are separate jobs. NNG detects a dead peer on every
transport, including `ipc`, `tcp` and `wss`, and reports it as a pipe event.
Starting a new process is a supervisor's job, and no transport does it. So:

- **Long or side-effecting work uses pull workers.** A worker dials the server,
  claims a call under a lease bound to its pipe, and runs it. When the worker
  dies, the pipe-close hook returns the call to `pending`. A supervisor outside
  the server (systemd, a scheduler array, mirai daemons) keeps the worker count;
  the server only needs detection.
- **Short pure handlers use Rducks UDFs** inside the statement. The Rducks
  `ipc` pool started those processes, so it replaces them.

WebSocket transport (`ws`, `wss`) matters where workers cross hosts, proxies or
firewalls. It does not change liveness.

## Primitives

ducknng provides the kernel:

| Id | Primitive | State |
|---|---|---|
| K1 | Fixed verb: one registered method runs one SQL statement; arbitrary SQL is not registered | Exists: `ducknng_register_sql_method`, `ducknng_unregister_family` |
| K2 | Caller context in SQL, with the delivering pipe | `ducknng_request_subject()` returns `pipe_id` |
| K3 | Pipe-close hook: registered SQL runs when an admitted pipe closes, with `ducknng_request_subject()` describing that pipe | In progress: `ducknng_register_pipe_close_hook()` |
| K4 | Timer hook: registered SQL runs every N ms on any service, with run and failure counts | In progress: `ducknng_register_timer_hook()` replaces `ducknng_register_http_worker()` |
| K5 | Blob verbs through DuckDB's file system: create-only put hashed while written, ranged get, size | To build; `DUCKDB_FILE_FLAG_CREATE_NEW` exists, list, stat and delete do not |
| K6 | Change notification: a verb that changes a call publishes on a PUB socket; NNG clients subscribe directly, HTTP clients through `ducknng_add_event_route` as Server-Sent Events | Subscription side exists; publishing from a SQL method is to check |

Rducks provides the executor:

| Id | Primitive | State |
|---|---|---|
| R1 | R handler as a UDF in a worker process | Exists: `ipc` execution plan |
| R2 | Pool supervision: a dead `ipc` worker is replaced and its in-flight chunk fails at once | To build in Rducks; its NNG client pool already sees the pipe close |
| R3 | Cancel a running handler | Exists: interrupts cancel the queue and call `duckdb_interrupt` |

tarshare builds SQL patterns on top:

- **Put-if-absent returning the winner**, for publish, spawn, step and event.
- **Lease with two liveness modes**: pipe-bound (K2, K3) for idempotent work,
  token and deadline (K4 reaps) for side effects.
- **Pin with an owner**, taken in the statement that looks the result up. A
  call that ends releases its pins.

Blobs live wherever DuckDB's file system reaches: a local path, or a bucket
through `httpfs` installed on the server. Clients never need `httpfs`.
Presigned direct-to-bucket transfer is later work.

## Names

Every exported function carries the `tarshare_` prefix, except the target
factories `tar_shared()` and `tar_shared_raw()`, which keep the `tar_` prefix
that target factories share across the targets ecosystem.

| Now | Becomes |
|---|---|
| `shared_cache()` | `tarshare_cache()` |
| `shared_serve()`, `ca_serve()` | `tarshare_serve()` |
| `ca_open()`, `ca_connect()` | `tarshare_connect()`: a path opens locally, a URL connects to a server |
| `ca_close()` | `tarshare_disconnect()` |
| `ca_runtime()` | `tarshare_status()` |
| `shared_run()` | `tarshare_run()` |
| `shared_repository()`, `shared_cas_*()` | `tarshare_repository()`, `tarshare_cas_*()` |
| `shared_context()`, `shared_file()`, `shared_file_vector()`, `shared_path()` | `tarshare_context()`, `tarshare_file()`, `tarshare_file_vector()`, `tarshare_path()` |
| `shared_gc()`, `shared_owner()`, `shared_retain()`, `shared_release()`, `shared_references()` | `tarshare_gc()`, `tarshare_owner()`, `tarshare_retain()`, `tarshare_release()`, `tarshare_references()` |
| (new) | `tarshare_handler()`: register a handler |
| `ca_spawn()`, `ca_result()`, `ca_inspect()`, `ca_cancel()`, `ca_tasks()` | `tarshare_task_spawn()`, `tarshare_task_result()`, `tarshare_task_inspect()`, `tarshare_task_cancel()`, `tarshare_task_list()` |
| `ca_step()`, `ca_sleep()`, `ca_heartbeat()`, `ca_process()` | `tarshare_step()`, `tarshare_sleep()`, `tarshare_heartbeat()`, `tarshare_process()` |
| `ca_work()`, `ca_run()`, `ca_claim()`, `ca_complete()`, `ca_fail()` | `tarshare_worker()` for external executors; the rest are internal |
| `ca_coordinator_start()`, `_stop()`, `_status()` | Removed: K4 runs maintenance |
| `ca_values`, `ca_conditions` topics; `canard_*` condition classes | `tarshare_values`, `tarshare_conditions`; `tarshare_*` classes |
| `tar_shared()`, `tar_shared_raw()` | Unchanged |

## Phases

| Phase | Work | Done when |
|---|---|---|
| 1 | ducknng K3, K4 | A killed client frees its lease row; a timer fires on an NNG-only service |
| 2 | ducknng K5; probe create-only on local disk and an S3-compatible store | Two concurrent puts of one hash leave one object on both |
| 3 | Rducks R2 | Killing a worker fails its call and the next call succeeds |
| 4 | tarshare server: schema and verbs as SQL methods, handlers through Rducks; `serve.R` and `manifest.tsv` go | The existing tarshare tests pass against the new server; the TLA+ spec is re-checked against the new transitions |
| 5 | Port CanardAbsurd's SQL, steps, values and tests under the new names; Quack and `tools/canard-coordinator` go | CanardAbsurd's tinytest and s7contract laws pass inside tarshare |
| 6 | Join: a running shared target is a call; steps inside it are child calls | Kill `tar_make()` mid-target; a second project's `tar_make()` reattaches and gets the result |
| 7 | Archive CanardAbsurd: final README pointing here, credit Absurd and Resonate, remove it from the r-universe catalog, archive the repository; delete ducknng's `examples/durable_workflows` | |
| Later | K6, presigned bucket transfer, planner support in ducknng | Not blocking; clients poll until K6 |

## Risks

- **Concurrency.** The TLA+ spec assumes one server step per request. The
  server starts with a serial service and widens only with evidence.
- **Two schedulers.** `targets` waits on a call and the call owns retries, so
  the two never retry the same work.
- **Bucket create-only.** If `CREATE_NEW` is not atomic through `httpfs`, the
  index row decides the winner and a duplicate upload is wasted work, not a
  wrong result.
- **Bytes through the server** until presigned transfer exists.
- **Server dependencies:** DuckDB, ducknng, Rducks, and `httpfs` for buckets.
  Clients need only the ducknng client side.

## Lineage

The call model and replay come from Absurd and Resonate through CanardAbsurd.
The cache identity and retention come from tarshare and Nextflow's global
cache. The README states both.
