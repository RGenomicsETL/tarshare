# tarshare Architecture

`tarshare` separates **coordination** (run state, monotonic fencing epochs, ordered event logs, signals, leases, pins, and holds) from **bulk data storage** (content-addressed blobs and streaming file bundles).

## Storage model

1. **Inline fast path (`<= 256 KiB`):** Small R results and step checkpoints live inside the run or event record. A cache hit needs one round trip and no blob read.
2. **Content-addressed object store (`ducknng_obj_*`):** Large R values and `format = "file"` bundles live under `blobs/<aa>/<sha256>`. The `TSAR0002` bundle format includes a SHA-256 digest for each member.

One coordinator owns the DuckDB metadata database and exposes atomic SQL verbs over NNG. Blob storage uses `ducknng_obj_*` with a local directory or an S3-compatible bucket. Clients with storage access transfer blobs directly. Other clients relay 4 MiB chunks over NNG.

## Local coordinator lifecycle

`tarshare_connect(path)` starts or joins a coordinator for processes on one host. The coordinator owns `path/tarshare.duckdb` and listens on local IPC. It runs in an independent R process and survives client disconnection and the R session that starts it.

An OS file lock serializes start and stop requests. A separate lifetime lock gives one local coordinator exclusive ownership of the directory. A pending child must hold the lifetime lock and match the current startup token before it can open the database.

The coordinator publishes its endpoint and instance token atomically after startup. Clients verify the instance token during connection. The OS releases locks after a crash. Startup replaces stale endpoint data and opens the durable database.

`tarshare_stop(path)` cancels pending startup tokens under the lifetime lock, or requests shutdown of the active instance and waits for that lock. It disconnects all clients. Shutdown does not force-kill the coordinator. A later directory connection starts a new instance and reuses the database and blobs. Startup resets interrupted runs to runnable state with higher fencing epochs.

Unix sockets reside in the daemon's private R temporary directory. Windows uses a named pipe with OS access controls. Directory connections are local to one host. Use a served URL for multiple hosts. Configure TLS, peer allowlists, and blob storage through `tarshare_serve()`. Server startup logs for directory connections are in `path/.tarshare-server.log`.

## Protocol & formal verification

The protocol is formally specified in [design/spec/TarshareV2.tla](spec/TarshareV2.tla) and checked with TLC (`TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh`):

- **Monotonic epoch fencing:** Every lease acquisition, disconnect, suspend, cancel, or publish increments `runs.epoch`. Every state mutation (`step_begin`, `step_commit`, `suspend`, `fail`, `publish`) verifies `lease` and `epoch`, preventing stale workers from overwriting live runs or step records.
- **Ordered event log:** `tarshare_step()` assigns sequential indices `1, 2, ...` and records `"started"` intent before it executes user code. It commits `"completed"` with inline or CAS artifacts for both `"rds"` and `"file"` formats. A replayed step with a different name raises `tarshare_replay_mismatch`.
- **Non-blocking suspension:** `tarshare_sleep()` checkpoints an absolute wake timestamp and transitions the run to `"suspended"` while releasing the worker's lease. `tarshare_wait_signal()` consumes a queued signal or suspends until `tarshare_signal()` arrives.
- **Two-phase non-quiescent GC:** `tarshare_collect()` separates index eviction from physical blob deletion through `ducknng_obj_delete()`. Pinned runs remain. Unpinned runs follow `max_bytes` LRU and `max_age` TTL limits. Abandoned open runs expire after `run_ttl`. Artifacts remain protected by retained runs, open events, signals, and connection-scoped `read_holds` and `upload_holds`.
- **TLC results:** Exhaustively verified across 2,905,360 distinct states (`TarshareV2.cfg` and `TarshareV2Await.cfg`) covering 12 safety invariants (`TypeOK`, `ActionsHaveObjects`, `StepArtifactsHaveObjects`, `PinsHold`, `FetchSafe`, `OneResult`, `LeaseOnLiveConnection`, `EpochFencing`, `OpenOrPublished`, `StepAgreement`, `SingleFlight`, `EffectOnce`), temporal liveness (`Completes`, `AwaitersServed`), and 8 seeded-bug mutants.
