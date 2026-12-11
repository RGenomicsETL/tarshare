library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({
  path <- ts_tempdir("ts-local lifecycle-'")
  workers <- list()
  on.exit({
    for (p in workers) if (p$is_alive()) p$kill()
    tarshare_stop(path)
    unlink(path, recursive = TRUE)
  }, add = TRUE)

  # Independent launchers racing on one directory join the same coordinator.
  gate <- file.path(path, "launch")
  workers <- lapply(seq_len(2L), function(i) callr::r_bg(
    function(path, gate) {
      while (!file.exists(gate)) Sys.sleep(0.02)
      st <- tarshare::tarshare_connect(path)
      on.exit(tarshare::tarshare_disconnect(st))
      value <- suppressMessages(tarshare::tarshare_run(21L * 2L, store = st))
      list(token = st$instance_token, url = st$url, value = value)
    }, args = list(path = path, gate = gate), libpath = .libPaths()
  ))
  file.create(gate)
  for (p in workers) p$wait(timeout = 60000)
  results <- lapply(workers, function(p) p$get_result())
  expect_identical(length(unique(vapply(results, `[[`, "", "token"))), 1L)
  expect_identical(length(unique(vapply(results, `[[`, "", "url"))), 1L)
  expect_true(grepl("^ipc://", results[[1L]]$url))
  expect_true(all(vapply(results, function(x) identical(x$value, 42L), logical(1))))

  # The launching R processes have exited; their coordinator remains usable.
  st <- tarshare_connect(path)
  on.exit(tarshare_disconnect(st), add = TRUE, after = FALSE)
  expect_identical(st$instance_token, results[[1L]]$token)
  expect_identical(st$target, normalizePath(path, winslash = "/"))
  hit <- ts_capture_events(tarshare_run(21L * 2L, store = st))
  expect_identical(hit$value, 42L)
  expect_identical(hit$events, "hit")
  expect_identical(nrow(tarshare_runs(st)), 1L)

  # Directory connections retain connection-scoped leases and epoch fencing.
  other <- tarshare_connect(path)
  on.exit(tarshare_disconnect(other), add = TRUE, after = FALSE)
  args <- list(key = "local-disconnect", format = "rds", owner = NULL, parent_key = NULL)
  claim <- tarshare:::tarshare_store_call(other, "claim", args)
  expect_identical(claim$state, "leased")
  expect_identical(tarshare:::tarshare_store_call(st, "claim", args)$state, "busy")
  tarshare_disconnect(other)
  deadline <- proc.time()[["elapsed"]] + 5
  repeat {
    takeover <- tarshare:::tarshare_store_call(st, "claim", args)
    if (identical(takeover$state, "leased") || proc.time()[["elapsed"]] >= deadline) break
    Sys.sleep(0.02)
  }
  expect_identical(takeover$state, "leased")
  expect_true(as.numeric(takeover$epoch) > as.numeric(claim$epoch))

  # A crashed coordinator releases its lifetime lock; published data persists.
  endpoint <- jsonlite::fromJSON(file.path(path, ".tarshare-server.json"))
  tarshare_disconnect(st)
  expect_true(tools::pskill(endpoint$pid, signal = 9L))
  lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 10000)
  expect_true(!is.null(lifetime))
  if (!is.null(lifetime)) filelock::unlock(lifetime)
  st <- tarshare_connect(path)
  expect_false(identical(st$instance_token, endpoint$instance_token))
  hit <- ts_capture_events(tarshare_run(21L * 2L, store = st))
  expect_identical(hit$value, 42L)
  expect_identical(hit$events, "hit")

  # Explicit stop is synchronous and idempotent; reconnect starts a new server.
  token <- st$instance_token
  tarshare_disconnect(st)
  tarshare_stop(path)
  expect_false(file.exists(file.path(path, ".tarshare-server.json")))
  expect_silent(tarshare_stop(path))
  st <- tarshare_connect(path)
  expect_false(identical(st$instance_token, token))
  writeLines(token, file.path(path, ".tarshare-stop"))
  Sys.sleep(0.1)
  expect_identical(tarshare:::tarshare_store_call(st, "info")$instance_token, st$instance_token)
  expect_identical(ts_quiet_run(tarshare_run(21L * 2L, store = st)), 42L)

  expect_error(tarshare_connect("s3://bucket/prefix"), "tarshare_serve")
  expect_error(tarshare_connect("https://example.test/store"), "Unsupported tarshare URL")
  expect_error(tarshare_connect(path, obj_options = list(region = "us-east-1")), "Configure TLS and blob options")
})

local({
  # Shutdown cancels a pending launch before its child acquires ownership.
  path <- ts_tempdir("ts-local-pending-")
  on.exit({tarshare_stop(path); unlink(path, recursive = TRUE)})
  token <- "pending-launch"
  writeLines(token, file.path(path, ".tarshare-start"))
  gate <- file.path(path, "continue")
  child <- callr::r_bg(function(path, gate, token) {
    file.create(file.path(path, "waiting"))
    while (!file.exists(gate)) Sys.sleep(0.02)
    tarshare:::tarshare_local_run(path, 262144L, token)
  }, args = list(path = path, gate = gate, token = token), libpath = .libPaths())
  on.exit(if (child$is_alive()) child$kill(), add = TRUE, after = FALSE)
  deadline <- proc.time()[["elapsed"]] + 10
  while (!file.exists(file.path(path, "waiting")) && proc.time()[["elapsed"]] < deadline) Sys.sleep(0.02)
  expect_true(file.exists(file.path(path, "waiting")))
  tarshare_stop(path)
  expect_false(file.exists(file.path(path, ".tarshare-start")))
  file.create(gate)
  child$wait(timeout = 10000)
  expect_false(child$is_alive())
  expect_null(child$get_result())
  expect_false(file.exists(file.path(path, ".tarshare-server.json")))
  expect_false(file.exists(file.path(path, "tarshare.duckdb")))
  st <- tarshare_connect(path)
  on.exit(tarshare_disconnect(st), add = TRUE, after = FALSE)
  expect_identical(ts_quiet_run(tarshare_run(4L + 5L, store = st)), 9L)
})

local({
  # Failed startup releases ownership and leaves a useful diagnostic log.
  path <- ts_tempdir("ts-local-invalid-db-")
  on.exit({tarshare_stop(path); unlink(path, recursive = TRUE)})
  db <- file.path(path, "tarshare.duckdb")
  writeBin(charToRaw("invalid database"), db)
  expect_error(tarshare_connect(path), "did not become ready")
  expect_false(file.exists(file.path(path, ".tarshare-server.json")))
  expect_true(file.exists(file.path(path, ".tarshare-server.log")))
  lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 0)
  expect_true(!is.null(lifetime))
  if (!is.null(lifetime)) filelock::unlock(lifetime)
  unlink(db)
  st <- tarshare_connect(path)
  on.exit(tarshare_disconnect(st), add = TRUE, after = FALSE)
  expect_identical(ts_quiet_run(tarshare_run(2L + 3L, store = st)), 5L)
})

local({
  # Startup and stop time out without killing a process that holds the lock.
  path <- ts_tempdir("ts-local-blocked-")
  on.exit(unlink(path, recursive = TRUE))
  holder <- callr::r_bg(function(path) {
    lock <- filelock::lock(file.path(path, ".tarshare-server.lock"))
    on.exit(filelock::unlock(lock))
    file.create(file.path(path, "locked"))
    Sys.sleep(60)
  }, args = list(path = path), libpath = .libPaths())
  on.exit(holder$kill(), add = TRUE, after = FALSE)
  deadline <- proc.time()[["elapsed"]] + 10
  while (!file.exists(file.path(path, "locked")) && proc.time()[["elapsed"]] < deadline) Sys.sleep(0.02)
  expect_true(file.exists(file.path(path, "locked")))
  expect_error(tarshare_connect(path, timeout = 0.1), "did not become ready")
  expect_error(tarshare_stop(path, timeout = 0.1), "not force-killed")
  expect_true(holder$is_alive())
})
