# tarshare <a href="https://rgenomicsetl.github.io/tarshare/"><img src="man/figures/logo.png" align="right" height="139" alt="tarshare logo" /></a>

<!-- README.md is generated from README.Rmd by knitr. Edit README.Rmd, then run
     knitr::knit("README.Rmd", "README.md"). CI fails if the two drift. -->

<!-- badges: start -->
[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![R-CMD-check](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml)
[![Documentation](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml)
[![R-universe version](https://RGenomicsETL.r-universe.dev/tarshare/badges/version)](https://RGenomicsETL.r-universe.dev/tarshare)
<!-- badges: end -->



`tarshare` provides content-addressed durable execution and shared result caching for R and [`targets`](https://docs.ropensci.org/targets/) pipelines.

Each computation has a key derived from its normalized AST, inputs, helper closures, package versions, execution context, output format, and RNG seed.

One ducknng coordinator owns the DuckDB metadata store. It provides connection-scoped leases, epoch fencing, pins, and read/upload holds. Blob storage can use a local directory or an S3-compatible bucket.

- **Directory connection:** `tarshare_connect("/local/cache")` starts or joins a persistent coordinator for processes on one host. It survives client disconnection and the launching R session. Use `tarshare_stop("/local/cache")` for explicit shutdown. Startup and shutdown use OS file locks.
- **Served connection:** `tarshare_serve()` exposes the same protocol to clients through a served URL. Configure TLS and peer allowlists for remote access. Set `obj_root` and `obj_options` on the server to select blob storage.

Small values (`<= 256 KiB`) stay inline. Clients transfer large blobs directly when storage is accessible, or relay bytes through the coordinator without storage credentials.

## Installation

```r
install.packages("tarshare", repos = c("https://rgenomicsetl.r-universe.dev", getOption("repos")))
```

## Quick start


``` r
library(tarshare)

dir_store <- tempfile("tarshare-demo-")
st <- tarshare_connect(dir_store, owner = "demo")

# Portable profile alpha-normalizes explicit input names: both calls share one key
res1 <- tarshare_run(x * 2 + 1, store = st, inputs = list(x = 20))
res2 <- tarshare_run(a * 2 + 1, store = st, inputs = list(a = 20))
c(res1 = res1, res2 = res2)
#> res1 res2 
#>   41   41

# Real R objects (models, formulas, NSE expressions, data.table) work natively
df <- data.frame(x = 1:10, y = 3 * (1:10) + 2)
fit <- tarshare_run(lm(y ~ x, data = df), store = st, inputs = list(df = df))
coef(fit)
#> (Intercept)           x 
#>           2           3

tarshare_disconnect(st)
tarshare_stop(dir_store)
unlink(dir_store, recursive = TRUE)
```

## Durable multi-step runs, timers, and signals

Long computations checkpoint ordered steps (`tarshare_step()` for both `"rds"` and `"file"` values, plus `tarshare_step_retrying()`). `tarshare_sleep()` and `tarshare_wait_signal()` release the worker's lease while suspended so worker pools never deadlock waiting on external events.


``` r
dir_dur <- tempfile("tarshare-dur-")
st <- tarshare_connect(dir_dur, owner = "ops")

h <- tarshare_dispatch("approve_model", list(alpha = 0.05), store = st)
handlers <- list(
  approve_model = function(alpha) {
    score <- tarshare_step("train", round(1 - alpha, 3))
    decision <- tarshare_wait_signal("review")
    list(score = score, reviewer = decision$by)
  }
)

# Worker runs step 1, suspends on "review", and releases its lease immediately
tarshare_worker(st, handlers, max_runs = 1L, idle_timeout = 1)
tarshare_status(h)$state
#> [1] "suspended"

# External process delivers the durable signal; worker replays step 1 and finishes
tarshare_signal(h, "review", payload = list(by = "ci-bot"))
tarshare_worker(st, handlers, max_runs = 1L, idle_timeout = 1)
tarshare_await(h, timeout = 2)
#> $score
#> [1] 0.95
#> 
#> $reviewer
#> [1] "ci-bot"

tarshare_disconnect(st)
tarshare_stop(dir_dur)
unlink(dir_dur, recursive = TRUE)
```

## `targets` integration

`tar_shared()` resolves the store at runtime via `tarshare_use_store()` (or `TARSHARE_URL` / `TARSHARE_STORE`), keeping URLs, mirror paths, TLS passwords, and S3 credentials out of `_targets/meta/meta`. Switching transports never invalidates up-to-date targets.

```r
library(targets)
library(tarshare)

tarshare_use_store(tarshare_connect(Sys.getenv("TARSHARE_URL"), owner = "cohort-v2"))

list(
  tar_shared(cleaned, clean_counts(raw_counts)),
  tar_shared(model_fit, lm(y ~ x, data = cleaned)),
  tar_target(report, render_summary(model_fit), repository = tarshare_repository())
)
```

## Two-tier garbage collection

- `tarshare_sync_pins()` and `tarshare_sync_targets()` replace an owner's pin set atomically with the live keys of the current pipeline.
- `tarshare_collect(store, max_bytes = ..., max_age = ..., run_ttl = ...)` runs two-phase GC: evicting unpinned published runs by LRU/TTL and reaping abandoned open runs, then physically deleting unreferenced blobs via `ducknng_obj_delete()` while honoring active `read_holds` and `upload_holds`.
- `tarshare_mirror_prune(store, max_bytes = ...)` prunes materialized client mirrors by LRU access time.

## Model conformance

![R clients exercise the real service. Observed states and the Tarshare model feed a replay checker, with SQL mutants as negative controls.](man/figures/conformance.svg)

[Tarshare.tla](design/spec/Tarshare.tla) specifies leases, fencing epochs, retention, artifact holds, and durable-run transitions.

The [conformance gate](design/conformance/README.md) drives concrete R clients against a real ducknng service. It compares database snapshots and verified artifact data with executions admitted by the model. The same checker must reject seeded defects in the registered SQL.

This is bounded conformance evidence for the tested coordinator schedules, not a proof of every R code path. TLC safety and liveness checks on the model are separate from implementation conformance. See [the architecture](design/architecture.md) for the protocol's scope.
