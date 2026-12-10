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

Each computation is keyed by its normalized AST, explicit inputs, helper closures, package versions, execution context, output format, and reproducible RNG seed. Results are computed once per key and shared across processes, projects, and hosts using one uniform API over three backends:

- **Served control plane (`tarshare_serve()`)**: a lightweight DuckDB metadata store over NNG (`ducknng`) with connection-scoped leases, mutual TLS (`auth_mode = 2`) with peer allowlists, inline storage for small values (`<= 256 KiB`), and direct or chunk-relayed CAS blobs (local directory or S3).
- **Serverless local directory (`tarshare_connect("/shared/dir")`)**: multi-process, lock-free sharing with zero server process and zero DuckDB file lock via atomic POSIX `link()`/`rename()` conditional puts (`ducknng_obj_*`).
- **Serverless S3 object store (`tarshare_connect("s3://bucket/prefix", obj_options = ...)`)**: zero-server coordination directly over AWS S3, MinIO, Cloudflare R2, or GCS S3-interop using pure-C SigV4 conditional PUT (`If-None-Match: *` and `If-Match: <etag>`) and monotonic epoch fencing.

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

## Formal verification

The protocol state machine is specified in [design/spec/TarshareV2.tla](design/spec/TarshareV2.tla) and model-checked with TLC across 2.9 million distinct states (12 safety invariants, liveness, and 8 seeded-bug mutants). See [design/architecture.md](design/architecture.md) for the full design.
