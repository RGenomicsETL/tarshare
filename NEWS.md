# tarshare 0.2.0

* Unified content-addressed durable execution and shared caching across three uniform backends: served DuckDB + `ducknng` control plane (`tarshare_serve()`), serverless lock-free local directory object store (`tarshare_connect(dir)`), and serverless S3-compatible object store (`tarshare_connect("s3://bucket/prefix", obj_options = ...)` via SigV4 conditional PUT and monotonic epoch fencing).
* Inline storage for small payloads (`<= 256 KiB`) with streaming 64-bit CAS artifact storage (`TSAR0002` file bundles and `ducknng_obj_*` direct or NNG-relayed transfers).
* Ordered multi-step durable checkpointing (`tarshare_step()` supporting both `"rds"` and `"file"` formats, `tarshare_step_retrying()`, replay-mismatch detection), non-blocking timers (`tarshare_sleep()`), durable named signals (`tarshare_wait_signal()` / `tarshare_signal()`), async run handles (`tarshare_start()`, `tarshare_dispatch()`, `tarshare_await()`, `tarshare_all()`, `tarshare_race()`), and cascading parent/child cancellation (`tarshare_cancel()`).
* Native handling of `data.table`, `formula`/`lm`/`glm`/`ggplot`, NSE-safe explicit `inputs`, and `profile = c("portable", "strict")` keys with portable alpha-normalization.
* Two-tier non-quiescent GC (`tarshare_sync_pins()`, `tarshare_sync_targets()`, `tarshare_collect()` with LRU/TTL and physical `ducknng_obj_delete()`, plus `tarshare_mirror_prune()`) protected by connection-scoped read/upload holds.
* Credential-free `targets` integration (`tar_shared()`, `tar_shared_raw()`, `tarshare_use_store()`, `tarshare_repository()`).
* Formal TLA+ specification (`design/spec/TarshareV2.tla`) verified with TLC across 12 safety invariants, liveness, and 8 seeded-bug mutants.
