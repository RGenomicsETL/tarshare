source("helper-tarshare.R")

# One block per property of design/spec/TarshareStore.tla. Child R processes
# are clients of a store served by this process; each has its own mirror, as
# on another host.

if (!requireNamespace("callr", quietly = TRUE)) exit_file("callr is not installed")

# A child that runs one keyed command. The command appends to `log` when its
# step runs, marks the step recorded, sleeps for TARSHARE_TEST_SLEEP seconds
# and returns.
run_child <- function(fixture, name, log, sleep = 0) {
  child_process(fixture, function(url, mirror, log, sleep) {
    Sys.setenv(TARSHARE_TEST_SLEEP = sleep)
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    suppressMessages(tarshare::tarshare_run({
      value <- tarshare::tarshare_step("effect", {
        cat("effect\n", file = log, append = TRUE)
        Sys.getpid()
      })
      file.create(paste0(log, ".recorded"))
      Sys.sleep(as.numeric(Sys.getenv("TARSHARE_TEST_SLEEP")))
      value
    }, store, owner = "test"))
  }, mirror = file.path(fixture$root, name), log = log, sleep = sleep)
}

# The same command in this process.
run_here <- function(store, log) {
  Sys.setenv(TARSHARE_TEST_SLEEP = 0)
  suppressMessages(tarshare::tarshare_run({
    value <- tarshare::tarshare_step("effect", {
      cat("effect\n", file = log, append = TRUE)
      Sys.getpid()
    })
    file.create(paste0(log, ".recorded"))
    Sys.sleep(as.numeric(Sys.getenv("TARSHARE_TEST_SLEEP")))
    value
  }, store, owner = "test"))
}

# OneResult and SingleFlight: two hosts ask at once; one computes, both
# deliver its result.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  log <- file.path(fixture$root, "effects")
  a <- run_child(fixture, "a", log, sleep = 1)
  b <- run_child(fixture, "b", log, sleep = 1)
  a$wait(30000)
  b$wait(30000)
  expect_identical(a$get_result(), b$get_result())
  expect_identical(count_lines(log), 1L)
})()

# LeaseOnLiveConnection and Completes: a holder busy in its command keeps the
# lease without heartbeats; killing it hands the key to the next client at
# once, which replays the recorded step (EffectOnce).
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  log <- file.path(fixture$root, "effects")
  holder <- run_child(fixture, "holder", log, sleep = 60)
  wait_for(function() file.exists(paste0(log, ".recorded")))
  expect_true(holder$is_alive())
  holder$kill()
  start <- Sys.time()
  value <- run_here(fixture$store, log)
  expect_true(as.numeric(Sys.time() - start, units = "secs") < 10)
  expect_identical(count_lines(log), 1L)
  expect_false(identical(value, Sys.getpid()))
})()

# EffectOnce: a holder killed after the effect but before the record repeats
# the effect, as the property allows; one killed after the record does not.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  log <- file.path(fixture$root, "effects")
  child <- child_process(fixture, function(url, mirror, log) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    Sys.setenv(TARSHARE_TEST_SLEEP = 60)
    suppressMessages(tarshare::tarshare_run(
      tarshare::tarshare_step("effect", {
        cat("effect\n", file = log, append = TRUE)
        Sys.sleep(as.numeric(Sys.getenv("TARSHARE_TEST_SLEEP")))
      }), store, owner = "test"))
  }, mirror = file.path(fixture$root, "child"), log = log)
  wait_for(function() count_lines(log) == 1L)
  child$kill()
  Sys.setenv(TARSHARE_TEST_SLEEP = 0)
  suppressMessages(tarshare::tarshare_run(
    tarshare::tarshare_step("effect", {
      cat("effect\n", file = log, append = TRUE)
      Sys.sleep(as.numeric(Sys.getenv("TARSHARE_TEST_SLEEP")))
    }), fixture$store, owner = "test"))
  expect_identical(count_lines(log), 2L)
  expect_identical(nrow(tarshare_references(fixture$store)), 1L)
})()

# StepAgreement: a step record never changes; the first record wins and is
# what every later holder reads.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  key <- strrep("a", 64L)
  expect_identical(tarshare:::tarshare_rpc(store, "claim", list(key = key, owner = "t"))$state,
                   "leased")
  first <- tarshare:::tarshare_store_value(store, list(schema = 1L, format = "rds", value = 1))
  second <- tarshare:::tarshare_store_value(store, list(schema = 1L, format = "rds", value = 2))
  recorded <- tarshare:::tarshare_rpc(store, "step_record",
                                      list(key = key, name = "s", object = first))
  again <- tarshare:::tarshare_rpc(store, "step_record",
                                   list(key = key, name = "s", object = second))
  expect_identical(again$object, recorded$object)
  expect_identical(tarshare:::tarshare_rpc(store, "step_begin",
                                           list(key = key, name = "s"))$object, first)
})()

# A step needs the lease: a client without it cannot begin or record.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  other <- client_of(fixture, "other")
  on.exit(tarshare_disconnect(other), add = TRUE)
  key <- strrep("b", 64L)
  tarshare:::tarshare_rpc(fixture$store, "claim", list(key = key, owner = "t"))
  expect_identical(tarshare:::tarshare_rpc(other, "claim", list(key = key, owner = "t"))$state,
                   "busy")
  expect_error(tarshare:::tarshare_rpc(other, "step_begin", list(key = key, name = "s")),
               class = "tarshare_lease_lost")
})()

# ActionsHaveObjects: publication refuses an object the store does not hold,
# and an upload whose chunks do not match its ID.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  key <- strrep("c", 64L)
  tarshare:::tarshare_rpc(store, "claim", list(key = key, owner = "t"))
  expect_error(tarshare:::tarshare_rpc(store, "publish", list(key = key, object = strrep("d", 64L),
                                                              format = "rds", owner = "t")),
               class = "tarshare_storage_error")
  tarshare:::tarshare_rpc(store, "put", list(hash = strrep("e", 64L), seq = 0L), body = as.raw(c(0, 0, 0)))
  expect_error(tarshare:::tarshare_rpc(store, "put_end", list(hash = strrep("e", 64L), chunks = 1L)),
               "do not match")
  # chunk sequences must be contiguous from 0 to chunks - 1
  chunk_a <- as.raw(c(1, 2, 3))
  chunk_b <- as.raw(c(4, 5, 6))
  bad_hash <- digest::digest(
    paste0(digest::digest(chunk_a, algo = "sha256", serialize = FALSE),
           digest::digest(chunk_b, algo = "sha256", serialize = FALSE)),
    algo = "sha256", serialize = FALSE
  )
  tarshare:::tarshare_rpc(store, "put", list(hash = bad_hash, seq = -1L), body = chunk_a)
  tarshare:::tarshare_rpc(store, "put", list(hash = bad_hash, seq = 1L), body = chunk_b)
  expect_error(tarshare:::tarshare_rpc(store, "put_end", list(hash = bad_hash, chunks = 2L)),
               "do not match")
  expect_identical(tarshare:::tarshare_rpc(store, "claim", list(key = key, owner = "t"))$state,
                   "leased")
})()

# OpenOrPublished: a published key has no lease and no step records, and
# claiming it again pins and delivers the published result.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  log <- file.path(fixture$root, "effects")
  run_here(fixture$store, log)
  index <- fixture$server$con
  expect_identical(DBI::dbGetQuery(index, "SELECT count(*) AS n FROM leases")$n, 0)
  expect_identical(DBI::dbGetQuery(index, "SELECT count(*) AS n FROM steps")$n, 0)
  other <- client_of(fixture, "other")
  on.exit(tarshare_disconnect(other), add = TRUE)
  claim <- tarshare:::tarshare_rpc(other, "claim",
                                   list(key = DBI::dbGetQuery(index, "SELECT key FROM results")$key,
                                        owner = "other"))
  expect_identical(claim$state, "published")
  expect_identical(sort(tarshare_references(other)$owner), c("other", "test"))
  # recording a step for an already-published key is refused and leaves steps empty
  obj <- tarshare:::tarshare_store_value(other, list(schema = 1L, format = "rds", value = 99))
  expect_error(
    tarshare:::tarshare_rpc(other, "step_record",
                            list(key = DBI::dbGetQuery(index, "SELECT key FROM results")$key,
                                 name = "late", object = obj)),
    class = "tarshare_lease_lost"
  )
  expect_identical(DBI::dbGetQuery(index, "SELECT count(*) AS n FROM steps")$n, 0)
})()

# PinsHold and FetchSafe: collection keeps every pinned result and its
# objects, also while a reader downloads one; releasing the last pin lets
# collection delete both.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  value <- suppressMessages(tarshare_run(seq_len(3e5) + 0.5, store, owner = "kept"))
  reader <- child_process(fixture, function(url, mirror) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    replicate(20, {
      unlink(mirror, recursive = TRUE)
      dir.create(mirror)
      sum(suppressMessages(tarshare::tarshare_run(seq_len(3e5) + 0.5, store, owner = "reader")))
    })
  }, mirror = file.path(fixture$root, "reader"))
  while (reader$is_alive()) tarshare_collect(store)
  expect_identical(reader$get_result(), rep(sum(value), 20))
  objects <- function() DBI::dbGetQuery(fixture$server$con,
                                        "SELECT count(DISTINCT hash) AS n FROM objects")$n
  expect_identical(objects(), 1)
  tarshare_release(store, owner = "kept")
  tarshare_collect(store)
  expect_identical(objects(), 1)
  tarshare_release(store, owner = "reader")
  tarshare_collect(store)
  expect_identical(objects(), 0)
  expect_identical(nrow(tarshare_references(store)), 0L)
})()

# AwaitersServed: an awaiter in another process receives the result of a call
# a worker in a third process completes.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  key <- tarshare_spawn(fixture$store, "square", 7, owner = "test")
  awaiter <- child_process(fixture, function(url, mirror, key) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    tarshare::tarshare_await(store, key, timeout = 30)
  }, mirror = file.path(fixture$root, "awaiter"), key = key)
  worker <- child_process(fixture, function(url, mirror) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    tarshare::tarshare_worker(store, list(square = function(x) x^2), calls = 1)
  }, mirror = file.path(fixture$root, "worker"))
  worker$wait(30000)
  awaiter$wait(30000)
  expect_identical(awaiter$get_result(), 49)
})()

# A tar_make() killed inside a shared target resumes at the recorded step,
# from another project with its own targets store.
if (requireNamespace("targets", quietly = TRUE)) (function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  log <- file.path(fixture$root, "effects")
  project <- function(name) {
    dir <- file.path(fixture$root, name)
    dir.create(dir)
    writeLines(deparse(quote({
      library(targets)
      store <- tarshare::tarshare_connect(url = Sys.getenv("TARSHARE_TEST_URL"),
                                          mirror = "mirror")
      list(tarshare::tar_shared(fit, {
        value <- tarshare::tarshare_step("fit", {
          cat("fit\n", file = Sys.getenv("TARSHARE_TEST_LOG"), append = TRUE)
          40
        })
        file.create(paste0(Sys.getenv("TARSHARE_TEST_LOG"), ".recorded"))
        Sys.sleep(as.numeric(Sys.getenv("TARSHARE_TEST_SLEEP")))
        value + 2
      }, store))
    })), file.path(dir, "_targets.R"))
    dir
  }
  make <- function(dir, sleep) {
    setwd(dir)
    Sys.setenv(TARSHARE_TEST_SLEEP = sleep)
    targets::tar_make(callr_function = NULL, reporter = "silent")
    targets::tar_read(fit)
  }
  env <- c(callr::rcmd_safe_env(), TARSHARE_TEST_URL = fixture$server$url,
           TARSHARE_TEST_LOG = log)
  killed <- callr::r_bg(make, list(project("a"), 60), env = env, libpath = .libPaths(),
                        supervise = TRUE)
  wait_for(function() file.exists(paste0(log, ".recorded")))
  killed$kill()
  value <- callr::r(make, list(project("b"), 0), env = env, libpath = .libPaths())
  expect_identical(value, 42)
  expect_identical(count_lines(log), 1L)
})()
