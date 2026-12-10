library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({

tmp <- ts_tempdir("ts-dur-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

check_durability <- function(label, st) {
  # 1. Loop-safe ordered steps + file step + crash/replay + replay-mismatch detection
  runs <- 0L
  k <- paste0("dur-steps-", label)
  expect_error(
    ts_quiet_run(tarshare_run({
      acc <- 0L
      for (i in 1:3) {
        acc <- acc + tarshare_step("iter", { runs <<- runs + 1L; i * 10L })
      }
      f <- tarshare_step("dump", {
        runs <<- runs + 1L
        p <- tempfile(fileext = ".txt")
        writeLines(as.character(acc), p)
        p
      }, format = "file")
      stop("simulated crash")
    }, store = st, key = k)),
    "simulated crash",
    info = label
  )
  expect_identical(runs, 4L, info = label)

  # Inspect durable event log before completion
  evs <- tarshare_events(k, store = st)
  expect_identical(nrow(evs), 4L, info = label)
  expect_identical(evs$seq, 1:4, info = label)
  expect_true(all(evs$state == "completed"), info = label)

  # Replay mismatch detected cleanly
  mm <- tryCatch(
    ts_quiet_run(tarshare_run({ tarshare_step("bad_name", 1L) }, store = st, key = k)),
    tarshare_replay_mismatch = function(e) e
  )
  expect_true(inherits(mm, "tarshare_replay_mismatch"), info = label)

  # Resume completes without re-running steps 1..4
  final <- ts_quiet_run(tarshare_run({
    acc <- 0L
    for (i in 1:3) {
      acc <- acc + tarshare_step("iter", { runs <<- runs + 1L; -1L })
    }
    f <- tarshare_step("dump", { runs <<- runs + 1L; stop("should replay") }, format = "file")
    tail_v <- tarshare_step("finish", { runs <<- runs + 1L; as.integer(readLines(f)) + 5L })
    list(acc = acc, tail = tail_v)
  }, store = st, key = k))
  expect_identical(runs, 5L, info = label)
  expect_identical(final$acc, 60L, info = label)
  expect_identical(final$tail, 65L, info = label)

  # Published run clears transient event log (OpenOrPublished invariant)
  expect_identical(nrow(tarshare_events(k, store = st)), 0L, info = label)

  # 2. tarshare_step_retrying
  n_try <- 0L
  ok_val <- ts_quiet_run(tarshare_run({
    tarshare_step_retrying("flaky", {
      n_try <<- n_try + 1L
      if (n_try < 3L) stop("boom")
      "done"
    }, max_attempts = 4L, backoff = 0.01)
  }, store = st, key = paste0("retry-", label)))
  expect_identical(ok_val, "done", info = label)
  expect_identical(n_try, 3L, info = label)

  # 3. Non-blocking worker suspension: tarshare_sleep + tarshare_wait_signal / tarshare_signal
  hs <- tarshare_dispatch("sleeper", list(v = 4L), store = st, key = paste0("sleep-", label))
  hg <- tarshare_dispatch("waiter", list(v = 9L), store = st, key = paste0("sig-", label))
  handlers <- list(
    sleeper = function(v) {
      x <- tarshare_step("prep", v * 2L)
      tarshare_sleep(1.0, "pause")
      x + 1L
    },
    waiter = function(v) {
      x <- tarshare_step("prep", v + 1L)
      payload <- tarshare_wait_signal("go")
      x + payload$delta
    },
    failer = function() stop("hard failure")
  )
  ts_quiet_run(tarshare_worker(st, handlers, max_runs = 2L, poll = 0.02, idle_timeout = 1))
  expect_identical(tarshare_status(hs)$state, "suspended", info = label)
  expect_identical(tarshare_status(hg)$state, "suspended", info = label)

  tarshare_signal(hg, "go", payload = list(delta = 32L))
  Sys.sleep(1.1)
  ts_quiet_run(tarshare_worker(st, handlers, max_runs = 2L, poll = 0.02, idle_timeout = 1))
  expect_identical(tarshare_await(hs, timeout = 2), 9L, info = label)
  expect_identical(tarshare_await(hg, timeout = 2), 42L, info = label)

  # Worker terminal failure surfaces cleanly via tarshare_await
  hf <- tarshare_dispatch("failer", list(), store = st, key = paste0("fail-", label))
  ts_quiet_run(tarshare_worker(st, handlers, max_runs = 1L, poll = 0.02, idle_timeout = 1))
  expect_identical(tarshare_status(hf)$state, "failed", info = label)
  expect_error(tarshare_await(hf, timeout = 1), "hard failure", info = label)

  # 4. Cascading cancel across parent/child runs (published runs never cancelled)
  hp <- tarshare_dispatch("sleeper", list(v = 1L), store = st, key = paste0("par-", label))
  hc <- tarshare_dispatch("sleeper", list(v = 2L), store = st, key = paste0("ch-", label), parent = hp)
  tarshare_cancel(hp, cascade = TRUE)
  expect_identical(tarshare_status(hp)$state, "cancelled", info = label)
  expect_identical(tarshare_status(hc)$state, "cancelled", info = label)
  expect_error(tarshare_await(hc, timeout = 1), "cancelled", info = label)

  # Cancelling an already-published run preserves published state
  tarshare_cancel(hs)
  expect_identical(tarshare_status(hs)$state, "published", info = label)

  # 5. tarshare_runs() returns stable schema
  df_runs <- tarshare_runs(st)
  expect_true(is.data.frame(df_runs), info = label)
  expect_true(all(c("key", "state", "epoch", "format", "size_bytes") %in% names(df_runs)), info = label)
  expect_true(nrow(df_runs) >= 4L, info = label)
}

srv <- tarshare_serve(path = file.path(tmp, "srv"), collect_every = Inf)
on.exit(tarshare_stop(srv), add = TRUE)
st_rpc <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_rpc"), owner = "dur")
on.exit(tarshare_disconnect(st_rpc), add = TRUE)
check_durability("rpc", st_rpc)

st_obj <- tarshare_connect(file.path(tmp, "obj"), mirror = file.path(tmp, "m_obj"), owner = "dur")
on.exit(tarshare_disconnect(st_obj), add = TRUE)
check_durability("local_obj", st_obj)

# 6. Disconnect releases held server lease immediately (pipe-close hook)
st_drop <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_drop"))
k_drop <- "pipe-close-lease-test"
claim_drop <- tarshare:::tarshare_store_call(st_drop, "claim", list(key = k_drop, format = "rds", owner = NULL, parent_key = NULL))
expect_identical(claim_drop$state, "leased")
# Second client sees busy while st_drop is connected
claim_busy <- tarshare:::tarshare_store_call(st_rpc, "claim", list(key = k_drop, format = "rds", owner = NULL, parent_key = NULL))
expect_identical(claim_busy$state, "busy")
# Disconnect st_drop -> pipe-close hook frees lease + bumps epoch!
tarshare_disconnect(st_drop)
deadline <- Sys.time() + 2
repeat {
  claim_take <- tarshare:::tarshare_store_call(st_rpc, "claim", list(key = k_drop, format = "rds", owner = NULL, parent_key = NULL))
  if (identical(claim_take$state, "leased") || Sys.time() >= deadline) break
  Sys.sleep(0.05)
}
expect_identical(claim_take$state, "leased")
expect_true(as.numeric(claim_take$epoch) > as.numeric(claim_drop$epoch))

# 7. Async handles: tarshare_start + tarshare_all + tarshare_race (if callr installed)
if (requireNamespace("callr", quietly = TRUE)) {
  h1 <- tarshare_start({ Sys.sleep(0.1); x + 100 }, store = st_obj, inputs = list(x = 1))
  h2 <- tarshare_start({ x + 200 }, store = st_obj, inputs = list(x = 2))
  race <- tarshare_race(list(h1, h2), timeout = 15)
  vals <- tarshare_all(list(h1, h2), timeout = 15)
  expect_identical(vals, list(101, 202))
  expect_true(race$value %in% c(101, 202))
}
})
