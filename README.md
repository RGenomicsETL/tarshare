# tarshare <img src="man/figures/logo.svg" align="right" height="139" alt="tarshare hex sticker" />

<!-- README.md is generated from README.Rmd by knitr. Edit README.Rmd, then run
     knitr::knit("README.Rmd", "README.md"). CI fails if the two drift. -->

[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![R-CMD-check](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml)
[![Documentation](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml)
[![R-universe version](https://RGenomicsETL.r-universe.dev/tarshare/badges/version)](https://RGenomicsETL.r-universe.dev/tarshare)



tarshare gives [`targets`](https://docs.ropensci.org/targets/) pipelines
results that outlive the pipeline that made them. A target declared with
`tar_shared()` is keyed by what it computes, not by its name or its store, and
is computed once across every pipeline that shares the cache.

The aim is durable targets with durable execution: a running computation that
also outlives the R process that started it. Today tarshare provides durable
results, from a shared directory or from a store that serves one to other
hosts. Durable execution, a DuckDB server reached over
[ducknng](https://github.com/RGenomicsETL/ducknng) that owns calls, leases and
checkpoints and runs R handlers through
[Rducks](https://github.com/RGenomicsETL/Rducks), is designed in
[`design/durable-merge.md`](design/durable-merge.md) and not yet in the package.

## Installation

```r
install.packages("tarshare", repos = c("https://rgenomicsetl.r-universe.dev", "https://cloud.r-project.org"))
```

## A shared target

Point pipelines at one cache and declare the expensive step with `tar_shared()`
in place of `tar_target()`. Here are two projects, run in a temporary
directory. They keep separate stores and name the target differently.
`summarise_values()` appends a line to `runs.txt` each time it really runs; the
key does not see that file, so it does not change the key.


``` r
library(targets)

tar_script({
  library(tarshare)
  cache <- shared_cache("cache")
  summarise_values <- function(x) {
    write("run", "runs.txt", append = TRUE)
    c(mean = mean(x), spread = stats::sd(x))
  }
  list(
    tar_target(values, c(3, 5, 8, 13)),
    tar_shared(summary, summarise_values(values), cache)
  )
}, script = "project_a.R", ask = FALSE)

tar_script({
  library(tarshare)
  cache <- shared_cache("cache")
  summarise_values <- function(x) {
    write("run", "runs.txt", append = TRUE)
    c(mean = mean(x), spread = stats::sd(x))
  }
  list(
    tar_target(values, c(3, 5, 8, 13)),
    tar_shared(renamed_summary, summarise_values(values), cache)
  )
}, script = "project_b.R", ask = FALSE)

tar_make(script = "project_a.R", store = "store_a", reporter = "silent", callr_function = NULL)
tar_make(script = "project_b.R", store = "store_b", reporter = "silent", callr_function = NULL)
```

Both stores hold the result, and it was computed once:


``` r
tar_read(summary, store = "store_a")
#>     mean   spread 
#> 7.250000 4.349329
tar_read(renamed_summary, store = "store_b")
#>     mean   spread 
#> 7.250000 4.349329
readLines("runs.txt")
#> [1] "run"
```

`targets` still schedules the target, tracks its dependencies and invalidates
it as usual. Only the command is skipped on a hit.

## Outside targets

`shared_run()` is the same lookup for scripts and functions:


``` r
library(tarshare)
cache <- shared_cache("cache")
slow_square <- function(x) {
  write("run", "squares.txt", append = TRUE)
  x^2
}
shared_run(slow_square(1:4), cache)
#> [1]  1  4  9 16
shared_run(slow_square(1:4), cache)
#> [1]  1  4  9 16
readLines("squares.txt")
#> [1] "run"
```

## What the key covers

The key hashes the command's code, the values and functions it refers to
(followed through your own helpers), the versions of the packages it uses, the
format, the seed, and the R version and platform. It cannot see state read at
run time: options, environment variables, files opened by name, the locale,
external programs, databases. Declare that state, and pass the declared value
into the command:


``` r
options(analysis.scale = 2)
scale <- shared_context(options = "analysis.scale")
shared_run(10 * scale$options$analysis.scale, cache, context = scale)
#> [1] 20
```

[What makes two computations the
same](https://rgenomicsetl.github.io/tarshare/articles/identity.html) covers
file inputs, branch context and seeds.

## Hosts without a shared mount

`shared_serve()` runs a store on the host that owns the cache directory, and
`shared_cache()` given its URL connects to it over
[nanonext](https://github.com/r-lib/nanonext). Below, the store runs in a
background R process, and two more processes stand in for two hosts, each with
its own local mirror and no access to the cache directory. Across a network,
use a `tls+tcp://` URL with `tls = nanonext::tls_config(...)`.


``` r
store_url <- sprintf("tcp://127.0.0.1:%d", sample(20000:60000, 1L))
Sys.setenv(TARSHARE_TOKEN = "readme-token")
store <- callr::r_bg(
  function(url) tarshare::shared_serve("store_cache", url),
  args = list(store_url)
)
```




``` r
host <- function(url, mirror) {
  cache <- tarshare::shared_cache(url, mirror = mirror)
  fit <- function(n) {
    write("run", "fits.txt", append = TRUE)
    sum(seq_len(n))
  }
  tarshare::shared_run(fit(100), cache)
}
callr::r(host, list(store_url, "mirror_1"))
#> [1] 5050
callr::r(host, list(store_url, "mirror_2"))
#> [1] 5050
readLines("fits.txt")
#> [1] "run"
```



The store resolves each key, accepts the first result published for it, and
binds the computing client's lease to its connection, so a client that
crashes releases its key at once. `design/spec/TarshareStore.tla` models the
protocol.

## Limits

- **File results carry host paths.** Keys do not depend on where the cache is
  mounted, but a `format = "file"` result is handed to `targets` as a path, so
  workers of one pipeline must see the cache at the same path.
- **The directory mode needs a qualified filesystem**: advisory locks and
  atomic rename. NFS and SMB must be qualified per deployment; [Operating a
  shared cache](https://rgenomicsetl.github.io/tarshare/articles/operations.html)
  describes the harness. A store needs neither.
- **Collection is explicit and offline.** Results are pinned per owner and
  removed by `shared_release()` and `shared_gc()` while no pipeline runs.
- **Writers are trusted.** Reading a cached R object deserializes it, and a
  store checks a token, not who computed a result.
- **Execution is not durable yet.** A computation that dies mid-run leaves
  nothing behind, and the next run starts it again.

The server in [`design/durable-merge.md`](design/durable-merge.md) addresses
the last three: it owns the pins, so a timer collects online; it knows each
client's verified identity, so results can record who computed them; and it
keeps calls and checkpoints, so a computation resumes.

## Guides

[Get started](https://rgenomicsetl.github.io/tarshare/articles/tarshare.html),
[What makes two computations the
same](https://rgenomicsetl.github.io/tarshare/articles/identity.html),
[File outputs and
inputs](https://rgenomicsetl.github.io/tarshare/articles/files.html) and
[Operating a shared
cache](https://rgenomicsetl.github.io/tarshare/articles/operations.html).

## Lineage

The cache follows the idea of Nextflow's global cache: a key built from the
task, looked up before it runs. The durable-execution design comes from
[Absurd](https://github.com/earendil-works/absurd) and
[Resonate](https://www.resonatehq.io/) by way of CanardAbsurd, which it
replaces.

## Development

Tests use tinytest and live in `inst/tinytest/`. `README.md` is rendered from
this file with every chunk evaluated:

```r
knitr::knit("README.Rmd", "README.md")
```

License: GPL-3.
