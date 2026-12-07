# tarshare (development version)

* The store is a DuckDB database served over NNG by the ducknng extension.
  `tarshare_serve()` serves it on `tcp://`, `tls+tcp://`, `ipc://` or
  `inproc://`, with optional mutual TLS (`tls$ca`) and verified peer
  allowlists (`tls$peers`). `tarshare_connect()` describes it for clients,
  with `url` for a served store or `path` for a store opened by one process.
  Each protocol verb is a SQL method in the server database. Content objects
  can live in a DuckLake on a directory or an object store (`tarshare_lake()`).
* A lease on a key belongs to the client connection that took it and ends
  when the connection closes; a holder busy in a long command keeps it
  without heartbeats.
* `tarshare_step()` records the value of one stage of a command. A process
  that takes over a key after a crash reads recorded steps and runs only the
  rest.
* `tarshare_spawn()`, `tarshare_worker()`, `tarshare_await()`,
  `tarshare_calls()` and `tarshare_cancel()` run a queue of task calls with
  a bounded number of attempts.
* `tarshare_collect()` collects unpinned results and unreferenced objects;
  the server also collects on a timer. `tarshare_retain()` adds pins.
* Functions are named `tarshare_*`; `tar_shared()` and `tar_shared_raw()`
  take a `store`. Errors carry `tarshare_*` condition classes.
* Every key has a new value once.

# tarshare 0.1.0

Initial public release: cross-store computation reuse for `targets`, explicit
execution context, content-addressed results and file bundles, public CAS
integration, retained-owner garbage collection and tinytest coverage.

Four vignettes (get started, computation identity, file outputs and inputs,
operating a cache) and a pkgdown site at <https://rgenomicsetl.github.io/tarshare/>.
