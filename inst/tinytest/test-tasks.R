source("helper-tarshare.R")

# Task calls: spawn, worker, await, attempts and cancellation.

# spawning is idempotent per key and keeps a completed result
for_each_store(function(fixture) {
  store <- fixture$store
  key <- tarshare_spawn(store, "double", 2)
  expect_identical(tarshare_spawn(store, "double", 2), key)
  expect_identical(tarshare_worker(store, list(double = function(x) x * 2), calls = 5, idle = 0),
                   1L)
  expect_identical(tarshare_await(store, key), 4)
  expect_identical(tarshare_spawn(store, "double", 2), key)
  expect_identical(tarshare_worker(store, list(double = function(x) x * 2), idle = 0), 0L)
  named <- tarshare_spawn(store, "double", 3, id = "job-1")
  expect_identical(tarshare_spawn(store, "double", 3, id = "job-1"), named)
  expect_error(tarshare_spawn(store, "double", 4, id = "job-1"),
               class = "tarshare_spawn_conflict")
})

# workers take only calls whose handler names they know
for_each_store(function(fixture) {
  store <- fixture$store
  a <- tarshare_spawn(store, "a", 1)
  b <- tarshare_spawn(store, "b", 1)
  expect_identical(tarshare_worker(store, list(b = function(x) "b"), idle = 0), 1L)
  calls <- tarshare_calls(store)
  expect_identical(calls$state[calls$key == a], "queued")
  expect_identical(calls$state[calls$key == b], "completed")
  expect_true(is.character(calls$error))
  refs <- tarshare_references(store)
  expect_true(is.character(refs$object))
  expect_true(is.character(refs$format))
  expect_identical(tarshare_await(store, b), "b")
})

# steps preserve NULL and R values across attempts; a failure reruns only
# unfinished steps
for_each_store(function(fixture) {
  store <- fixture$store
  log <- file.path(fixture$root, "effects")
  handler <- function(x) {
    a <- tarshare_step("null", { cat("null\n", file = log, append = TRUE); NULL })
    b <- tarshare_step("frame", { cat("frame\n", file = log, append = TRUE);
                                  data.frame(x = factor("a")) })
    if (count_lines(log) < 3L) {
      cat("fail\n", file = log, append = TRUE)
      stop("first attempt fails")
    }
    list(a = a, b = b)
  }
  key <- tarshare_spawn(store, "steps", 1)
  tarshare_worker(store, list(steps = handler), idle = 0)
  expect_identical(tarshare_await(store, key), list(a = NULL, b = data.frame(x = factor("a"))))
  expect_identical(readLines(log), c("null", "frame", "fail"))
  expect_identical(tarshare_calls(store)$attempts, 2L)
})

# failures exhaust the attempt budget and await reports the error
for_each_store(function(fixture) {
  store <- fixture$store
  key <- tarshare_spawn(store, "fail", 1, max_attempts = 2)
  expect_identical(tarshare_worker(store, list(fail = function(x) stop("always")), idle = 0), 2L)
  calls <- tarshare_calls(store)
  expect_identical(calls$state, "failed")
  expect_identical(calls$attempts, 2L)
  expect_identical(calls$error, "always")
  expect_error(tarshare_await(store, key), class = "tarshare_task_failed")
  values <- tarshare_spawn(store, "value", 1, max_attempts = 1)
  tarshare_worker(store, list(value = function(x) new.env()), idle = 0)
  expect_error(tarshare_await(store, values), "self-contained")
  expect_error(tarshare_await(store, strrep("0", 64L)), class = "tarshare_task_failed")
  expect_error(tarshare_await(store, tarshare_spawn(store, "slow", 1), timeout = 0.1),
               class = "tarshare_timeout")
  expect_error(tarshare_spawn(store, "bad", 1, max_attempts = Inf), "integer")
  expect_error(tarshare_spawn(store, "bad", 1, max_attempts = 1.5), "integer")
  expect_error(tarshare_worker(store, list(a = identity), calls = -1), "nonnegative")
  expect_error(tarshare_worker(store, list(a = identity), calls = NA), "nonnegative")
})

# failed calls release their recorded steps for collection
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  key <- tarshare_spawn(store, "boom", 1, max_attempts = 1, owner = "tmp")
  tarshare_worker(store, list(boom = function(x) {
    tarshare_step("s1", seq_len(100))
    stop("failed after step")
  }), idle = 0)
  expect_identical(DBI::dbGetQuery(fixture$server$con, "SELECT count(*) AS n FROM steps")$n, 0)
  tarshare_release(store, "tmp")
  tarshare_collect(store)
  expect_identical(DBI::dbGetQuery(fixture$server$con, "SELECT count(*) AS n FROM objects")$n, 0)
})()

# a cancelled call cannot record steps or publish; the handler stops at its
# next step
if (requireNamespace("callr", quietly = TRUE)) (function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  log <- file.path(fixture$root, "effects")
  key <- tarshare_spawn(store, "slow", log)
  worker <- child_process(fixture, function(url, mirror) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    tarshare::tarshare_worker(store, list(slow = function(log) {
      tarshare::tarshare_step("one", cat("one\n", file = log, append = TRUE))
      while (!file.exists(paste0(log, ".go"))) Sys.sleep(0.02)
      tarshare::tarshare_step("two", cat("two\n", file = log, append = TRUE))
      "done"
    }), calls = 1)
  }, mirror = file.path(fixture$root, "worker"))
  wait_for(function() count_lines(log) == 1L)
  expect_identical(tarshare_calls(store)$state, "running")
  expect_identical(tarshare_cancel(store, key), "cancelled")
  file.create(paste0(log, ".go"))
  worker$wait(30000)
  expect_identical(readLines(log), "one")
  expect_identical(tarshare_calls(store)$state, "cancelled")
  expect_error(tarshare_await(store, key), class = "tarshare_task_failed")
})()

# a killed worker returns its call to the queue; the next worker resumes from
# the recorded steps, and the attempt counts against the budget
if (requireNamespace("callr", quietly = TRUE)) (function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  log <- file.path(fixture$root, "effects")
  key <- tarshare_spawn(store, "resume", log, max_attempts = 2)
  handler <- function(log) {
    a <- tarshare::tarshare_step("one", { cat("one\n", file = log, append = TRUE); 1 })
    file.create(paste0(log, ".recorded"))
    while (!file.exists(paste0(log, ".go"))) Sys.sleep(0.02)
    a + 1
  }
  worker <- child_process(fixture, function(url, mirror, handler) {
    store <- tarshare::tarshare_connect(url = url, mirror = mirror)
    tarshare::tarshare_worker(store, list(resume = handler), calls = 1)
  }, mirror = file.path(fixture$root, "worker"), handler = handler)
  wait_for(function() file.exists(paste0(log, ".recorded")))
  worker$kill()
  wait_for(function() tarshare_calls(store)$state == "queued")
  file.create(paste0(log, ".go"))
  tarshare_worker(store, list(resume = handler), idle = 0)
  expect_identical(tarshare_await(store, key), 2)
  expect_identical(readLines(log), "one")
  expect_identical(tarshare_calls(store)$attempts, 2L)
})()
