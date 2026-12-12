# tarshare 0.2.0

* Content-addressed durable execution and shared caching through one DuckDB + `ducknng` control plane, with local or S3-compatible blob storage. Directory connections start or join a persistent local coordinator. `tarshare_stop(path)` provides explicit shutdown.
* Inline storage for small payloads (`<= 256 KiB`) with streaming 64-bit CAS artifact storage (`TSAR0002` file bundles and `ducknng_obj_*` direct or NNG-relayed transfers).
* Ordered multi-step durable checkpointing (`tarshare_step()` supporting both `"rds"` and `"file"` formats, `tarshare_step_retrying()`, replay-mismatch detection), non-blocking timers (`tarshare_sleep()`), durable named signals (`tarshare_wait_signal()` / `tarshare_signal()`), async run handles (`tarshare_start()`, `tarshare_dispatch()`, `tarshare_await()`, `tarshare_all()`, `tarshare_race()`), and cascading parent/child cancellation (`tarshare_cancel()`).
* Native handling of `data.table`, `formula`/`lm`/`glm`/`ggplot`, NSE-safe explicit `inputs`, and `profile = c("portable", "strict")` keys with portable alpha-normalization.
* Two-tier non-quiescent GC (`tarshare_sync_pins()`, `tarshare_sync_targets()`, `tarshare_collect()` with LRU/TTL and physical `ducknng_obj_delete()`, plus `tarshare_mirror_prune()`) protected by connection-scoped read/upload holds.
* Credential-free `targets` integration (`tar_shared()`, `tar_shared_raw()`, `tarshare_use_store()`, `tarshare_repository()`).
* Durable coordinator-wide fencing tokens survive run collection and restart. Metadata JSON preserves exact tokens through `2^53 - 1`; sequence exhaustion fails closed.
* Formal TLA+ specification (`design/spec/Tarshare.tla`) checked with TLC under finite bounds for 12 safety invariants and liveness. Concrete R/SQL trace conformance, four SQL implementation mutants, and oracle contract checks run in CI. Eight model mutants test the model's safety and temporal properties.
