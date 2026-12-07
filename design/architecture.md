# tarshare Architecture

`tarshare` separates **coordination** (run state, monotonic fencing epochs, ordered event logs, signals, leases, pins, and holds) from **bulk data storage** (content-addressed blobs and streaming file bundles).

## Storage model

1. **Inline fast path (`<= 256 KiB`):** Small R results and step checkpoints live directly inside the run or event record so a cache hit completes in one round-trip without touching blob storage.
2. **Content-addressed object store (`ducknng_obj_*`):** Large R values and `format = "file"` bundles (`TSAR0002` streaming format with 64-bit JSON file manifests and per-member SHA-256 verification) live under `blobs/<aa>/<sha256>`.
   - **Served mode (`tarshare_serve()`):** A lightweight DuckDB database holds the control plane and exposes atomic SQL verbs over NNG (`ducknng`). Clients with direct access to the server's local directory or S3 bucket transfer blobs directly via `ducknng_obj_put_file()` / `ducknng_obj_get_file()`; remote clients without direct storage access stream 4 MiB chunks over NNG RPC.
   - **Serverless object-store mode (`tarshare_connect(dir)` or `tarshare_connect("s3://bucket/prefix", obj_options = ...)`):** Coordinates directly via `ducknng_obj_put(..., if_none_match = '*')` and `If-Match: <etag>` CAS on `runs/<key>.json` and `pins/<owner_hash>.json`, with zero server process and zero DuckDB file lock.

## Protocol & formal verification

The protocol is formally specified in [design/spec/TarshareV2.tla](spec/TarshareV2.tla) and checked with TLC (`TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh`):

- **Monotonic epoch fencing:** Every lease acquisition, disconnect, suspend, cancel, or publish increments `runs.epoch`. Every state mutation (`step_begin`, `step_commit`, `suspend`, `fail`, `publish`) verifies `lease` and `epoch`, preventing stale workers from overwriting live runs or step records.
- **Ordered event log:** `tarshare_step()` assigns sequential indices `1, 2, ...`, records `"started"` intent before executing user code, commits `"completed"` with inline or CAS artifacts (both `"rds"` and `"file"`), and raises `tarshare_replay_mismatch` if a replayed step's name diverges.
- **Non-blocking suspension:** `tarshare_sleep()` checkpoints an absolute wake timestamp and transitions the run to `"suspended"` while releasing the worker's lease. `tarshare_wait_signal()` consumes a queued signal or suspends until `tarshare_signal()` arrives.
- **Two-phase non-quiescent GC:** `tarshare_collect()` separates index eviction (pinned runs preserved, unpinned runs governed by `max_bytes` LRU and `max_age` TTL, abandoned open runs reaped after `run_ttl`) from physical blob deletion (`ducknng_obj_delete()`), protecting every artifact referenced by surviving runs, open events, signals, connection-scoped `read_holds`, and `upload_holds`.
- **TLC results:** Exhaustively verified across 2,905,360 distinct states (`TarshareV2.cfg` and `TarshareV2Await.cfg`) covering 12 safety invariants (`TypeOK`, `ActionsHaveObjects`, `StepArtifactsHaveObjects`, `PinsHold`, `FetchSafe`, `OneResult`, `LeaseOnLiveConnection`, `EpochFencing`, `OpenOrPublished`, `StepAgreement`, `SingleFlight`, `EffectOnce`), temporal liveness (`Completes`, `AwaitersServed`), and 8 seeded-bug mutants.
