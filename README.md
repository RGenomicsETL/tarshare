# tarshare <img src="man/figures/logo.svg" align="right" height="139" alt="tarshare hex sticker" />

<!-- README.md is generated from README.Rmd by knitr. Edit README.Rmd, then run
     knitr::knit("README.Rmd", "README.md"). CI fails if the two drift. -->

[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![R-CMD-check](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/R-CMD-check.yaml)
[![Documentation](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml/badge.svg)](https://github.com/RGenomicsETL/tarshare/actions/workflows/pkgdown.yaml)
[![R-universe version](https://RGenomicsETL.r-universe.dev/tarshare/badges/version)](https://RGenomicsETL.r-universe.dev/tarshare)



tarshare computes an R command once per key, across processes, projects and
hosts, and keeps the result in a store. The key covers what the command
computes, not where it runs or what it is called, so two
[`targets`](https://docs.ropensci.org/targets/) pipelines that declare the same
work under different names share one result. A command can record durable
steps: if the process running it dies, the next process to ask for the key
resumes after the last recorded step. The same store runs a queue of task
calls for worker processes.

The store is a DuckDB database served over NNG by the
[ducknng](https://github.com/RGenomicsETL/ducknng) extension. Each protocol
verb is a SQL statement in that database, and a lease on a key belongs to the
client connection that took it.

## Installation

```r
install.packages("tarshare", repos = c("https://rgenomicsetl.r-universe.dev", "https://cloud.r-project.org"))
```

## A shared target

Point pipelines at one store and declare the expensive step with
`tar_shared()` in place of `tar_target()`. Here are two projects, run in a
temporary directory. They keep separate `targets` stores and name the target
differently. `summarise_values()` appends a line to `runs.txt` each time it
really runs; the key does not see that file.


``` r
library(targets)

tar_script({
  library(tarshare)
  store <- tarshare_connect(path = "shared")
  summarise_values <- function(x) {
    write("run", "runs.txt", append = TRUE)
    c(mean = mean(x), spread = stats::sd(x))
  }
  list(
    tar_target(values, c(3, 5, 8, 13)),
    tar_shared(summary, summarise_values(values), store)
  )
}, script = "project_a.R", ask = FALSE)

tar_script({
  library(tarshare)
  store <- tarshare_connect(path = "shared")
  summarise_values <- function(x) {
    write("run", "runs.txt", append = TRUE)
    c(mean = mean(x), spread = stats::sd(x))
  }
  list(
    tar_target(values, c(3, 5, 8, 13)),
    tar_shared(renamed_summary, summarise_values(values), store)
  )
}, script = "project_b.R", ask = FALSE)

tar_make(script = "project_a.R", store = "store_a", reporter = "silent", callr_function = NULL)
tar_make(script = "project_b.R", store = "store_b", reporter = "silent", callr_function = NULL)
```

Both `targets` stores hold the result, and it was computed once:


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
it as usual. Only the command is skipped when the store has the result.

## Outside targets

`tarshare_run()` is the same lookup for scripts and functions. A store given
by `path` runs inside the R process that opens it:


``` r
library(tarshare)
store <- tarshare_connect(path = "shared")
slow_square <- function(x) {
  write("run", "squares.txt", append = TRUE)
  x^2
}
tarshare_run(slow_square(1:4), store)
#> [1]  1  4  9 16
tarshare_run(slow_square(1:4), store)
#> [1]  1  4  9 16
readLines("squares.txt")
#> [1] "run"
```

## A served store

Several processes, or hosts, share a store through `tarshare_serve()`. The
server runs on threads of the R process that starts it. Here two `callr`
processes stand in for two hosts; each downloads results into its own mirror.


``` r
server <- tarshare_serve("served")
served <- tarshare_connect(url = server$url, mirror = "mirror")

host <- function(url, mirror) {
  store <- tarshare::tarshare_connect(url = url, mirror = mirror)
  fit <- function(n) {
    write("run", "fits.txt", append = TRUE)
    sum(seq_len(n))
  }
  tarshare::tarshare_run(fit(100), store)
}
callr::r(host, list(server$url, "mirror_1"))
#> [1] 5050
callr::r(host, list(server$url, "mirror_2"))
#> [1] 5050
readLines("fits.txt")
#> [1] "run"
```

Across a network, serve on `tls+tcp://` with a certificate; see [Operating a
store](https://rgenomicsetl.github.io/tarshare/articles/operations.html).

## Durable steps

`tarshare_step()` records the value of one stage of a command. Below, a child
process runs `analysis()` and dies after its first step. This process then
asks for the same key: it takes over the lease at once, reads the recorded
`load` step and runs only `fit`.


``` r
analysis <- function() {
  data <- tarshare::tarshare_step("load", {
    write("load", "steps.txt", append = TRUE)
    c(2, 4, 9)
  })
  if (nzchar(Sys.getenv("CRASH_AFTER_LOAD"))) tools::pskill(Sys.getpid())
  tarshare::tarshare_step("fit", {
    write("fit", "steps.txt", append = TRUE)
    mean(data)
  })
}

child <- callr::r_bg(function(url, analysis) {
  Sys.setenv(CRASH_AFTER_LOAD = "yes")
  store <- tarshare::tarshare_connect(url = url, mirror = "mirror_child")
  tarshare::tarshare_run(analysis(), store)
}, list(server$url, analysis))
child$wait()
child$is_alive()
#> [1] FALSE
readLines("steps.txt")
#> [1] "load"

tarshare_run(analysis(), served)
#> [1] 5
readLines("steps.txt")
#> [1] "load" "fit"
```

The lease on a key belongs to the client connection, so a crash releases it
without a timeout. An effect inside a step that dies before its value is
recorded runs again: effects are at least once, values exactly once.

## A task queue

`tarshare_spawn()` queues a call of a named handler; `tarshare_worker()` runs
calls under the same leases and steps; `tarshare_await()` waits for the result.


``` r
call <- tarshare_spawn(served, "square", 12)

worker <- callr::r_bg(function(url) {
  store <- tarshare::tarshare_connect(url = url, mirror = "mirror_worker")
  tarshare::tarshare_worker(store, list(square = function(x) x^2), calls = 1)
}, list(server$url))

tarshare_await(served, call, timeout = 60)
#> [1] 144
tarshare_calls(served)[c("name", "state", "attempts")]
#>     name     state attempts
#> 1 square completed        1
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
scale <- tarshare_context(options = "analysis.scale")
tarshare_run(10 * scale$options$analysis.scale, store, context = scale)
#> [1] 20
```

[What makes two computations the
same](https://rgenomicsetl.github.io/tarshare/articles/identity.html) covers
file inputs, branch context and seeds.

## Limits

- **A store given by `path` belongs to one process at a time.** DuckDB locks
  the database file; use `tarshare_serve()` to share a store across processes
  or hosts.
- **Local `format = "file"` targets pass mirror paths to `targets`.**
  Downstream `tar_shared()` steps share keys across different client mirrors
  automatically. Within one pipeline, ordinary downstream `tar_target()` steps
  only see mirror paths on the host that created them when
  `repository = "local"`; set `repository = tarshare_repository(store)` (or
  another remote `targets` repository) to transfer files across workers that
  do not share a filesystem.
- **A hung holder keeps its lease.** Leases end when the client connection
  closes, not after a timer. Kill a stuck process, or cancel a task call with
  `tarshare_cancel()`. A remote host that loses power without closing its TCP
  socket keeps its lease until the OS drops the socket or the server restarts.
- **Effects run at least once.** Step values are recorded once; an effect
  whose process dies before `tarshare_step()` records it runs again.
- **Admitted writers are trusted.** Use mutual TLS (`tls = list(cert_key = ...,
  ca = ..., peers = ...)`) to authenticate clients and restrict who can
  connect; any admitted writer can publish R values that readers deserialize.

## How it works

Three rules hold the system together. The first step record and the first
published result win, and a later writer is handed the winner. A lease only
saves work: it belongs to one connection, ends when that connection closes,
and is needed to start a step. A reader pins a result in the statement that
finds it, and an object is deleted only when no result, step, queued call or
open upload refers to it.

The verbs (`claim`, `step_begin`, `step_record`, `publish`, `put`, `get`,
`spawn`, `take`, `cancel`, `collect` and a few more) are SQL methods in the
server's DuckDB database, each one transaction. Results, pins, steps and
calls persist in that database; leases and uploads live only as long as their
connection. Content objects live in the database or in a DuckLake on a
directory or an `s3://` bucket. The protocol is modelled in
[`design/spec/TarshareStore.tla`](design/spec/TarshareStore.tla) and checked
with TLC; [`design/durable-merge.md`](design/durable-merge.md) maps it to the
code.

## Guides

[Get started](https://rgenomicsetl.github.io/tarshare/articles/tarshare.html),
[What makes two computations the
same](https://rgenomicsetl.github.io/tarshare/articles/identity.html),
[File outputs and
inputs](https://rgenomicsetl.github.io/tarshare/articles/files.html),
[Durable steps and tasks](https://rgenomicsetl.github.io/tarshare/articles/durable.html),
[Use cases](https://rgenomicsetl.github.io/tarshare/articles/use-cases.html) and
[Operating a
store](https://rgenomicsetl.github.io/tarshare/articles/operations.html).

## Lineage

The result store follows the idea of Nextflow's global cache: a key built
from the task, looked up before it runs. Durable steps and task calls follow
[Absurd](https://github.com/earendil-works/absurd) and
[Resonate](https://www.resonatehq.io/).

## Development

Tests use tinytest and live in `inst/tinytest/`. `README.md` is rendered from
this file with every chunk evaluated:

```r
knitr::knit("README.Rmd", "README.md")
```

License: GPL-3.
