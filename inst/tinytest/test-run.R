source("helper-tarshare.R")

# Each block runs against a path store and a served store.

# NULL and structured R values keep types and attributes
for_each_store(function(fixture) {
  store <- fixture$store
  x <- data.frame(group = factor(c("a", "b")), date = as.Date(c("2020-01-01", NA)))
  run <- function() tarshare_run(x, store)
  expect_identical(events_of(run())$events, "compute")
  second <- events_of(run())
  expect_identical(second$events, "hit")
  expect_identical(second$value, x)
  expect_null(events_of(tarshare_run(NULL, store))$value)
  expect_identical(events_of(tarshare_run(NULL, store))$events, "hit")
})

# values larger than one transfer chunk round trip
for_each_store(function(fixture) {
  value <- tarshare_run(seq_len(5e5) + 0.5, fixture$store)
  expect_identical(events_of(tarshare_run(seq_len(5e5) + 0.5, fixture$store))$value, value)
  expect_identical(length(value), 500000L)
})

# file bundles keep structure and complete sidecars
for_each_store(function(fixture) {
  produce <- function() {
    first <- tarshare_path("a/data.txt")
    second <- tarshare_path("b/data.txt")
    writeLines("one", first)
    writeLines("two", second)
    writeLines("index", paste0(first, ".index"))
    c(first = first, second = second)
  }
  run <- function() tarshare_run(produce(), fixture$store, format = "file")
  first <- events_of(run())
  second <- events_of(run())
  expect_identical(second$events, "hit")
  expect_identical(first$value, second$value)
  expect_identical(names(second$value), c("first", "second"))
  expect_identical(readLines(second$value[[1L]]), "one")
  expect_identical(readLines(second$value[[2L]]), "two")
  expect_true(file.exists(paste0(second$value[[1L]], ".index")))
  expect_false(any(grepl(".stage-", second$value, fixed = TRUE)))
})

# directory outputs include empty subdirectories
for_each_store(function(fixture) {
  produce <- function() {
    root <- tarshare_path()
    dir.create(file.path(root, "empty"))
    writeLines("payload", file.path(root, "value.txt"))
    root
  }
  run <- function() tarshare_run(produce(), fixture$store, format = "file")
  path <- events_of(run())$value
  expect_true(dir.exists(file.path(path, "empty")))
  expect_identical(events_of(run())$events, "hit")
})

# a damaged mirror is downloaded again; the result is not recomputed
for_each_store(function(fixture) {
  produce <- function() {
    path <- tarshare_path("value.txt")
    writeLines("one", path)
    path
  }
  run <- function() tarshare_run(produce(), fixture$store, format = "file")
  path <- events_of(run())$value
  writeLines("two", path)
  repaired <- events_of(run())
  expect_identical(repaired$events, "hit")
  expect_identical(readLines(repaired$value), "one")
  writeLines("broken", file.path(dirname(dirname(path)), "record.rds"))
  expect_identical(readLines(events_of(run())$value), "one")
})

# errors publish nothing and release the key
for_each_store(function(fixture) {
  fail <- function() {
    writeLines("partial", tarshare_path("partial.txt"))
    stop("computation failed")
  }
  run <- function() tarshare_run(fail(), fixture$store, format = "file")
  expect_error(events_of(run()), "computation failed")
  expect_error(events_of(run()), "computation failed")
  expect_identical(nrow(tarshare_references(fixture$store)), 0L)
})

# files outside staging and symbolic links are rejected
for_each_store(function(fixture) {
  store <- fixture$store
  outside <- file.path(fixture$root, "outside.txt")
  writeLines("outside", outside)
  expect_error(events_of(tarshare_run(outside, store, format = "file")), "inside tarshare_path")
  expect_error(tarshare_path("x"), "running format")
  expect_error(events_of(tarshare_run(tarshare_path("../escape.txt"), store, format = "file")),
               "relative")
  if (.Platform$OS.type == "windows") return(invisible(NULL))
  expect_error(events_of(tarshare_run({
    out <- tarshare_path("linked.txt")
    file.symlink(outside, out)
    out
  }, store, format = "file")), "symbolic links")
})

# input content identity allows reuse across locations
for_each_store(function(fixture) {
  a <- file.path(fixture$root, "a.txt")
  b <- file.path(fixture$root, "b.txt")
  writeLines("first", a)
  file.copy(a, b)
  input <- tarshare_file(a)
  run <- function() tarshare_run(readLines(input), fixture$store)
  expect_identical(events_of(run())$events, "compute")
  input <- tarshare_file(b)
  expect_identical(events_of(run())$events, "hit")
  writeLines("other", b)
  input <- tarshare_file(b)
  expect_identical(events_of(run())$events, "compute")
  expect_identical(events_of(run())$value, "other")
  identified <- tarshare_file(file.path(fixture$root, "not-localized.txt"), id = "version-1")
  expect_identical(attr(identified, "tarshare_id"), "version-1")
})

# RNG state is restored after hits, misses and failures
for_each_store(function(fixture) {
  original_kind <- RNGkind()
  on.exit(do.call(RNGkind, as.list(original_kind)), add = TRUE)
  set.seed(937)
  before <- .Random.seed
  run <- function() tarshare_run(stats::rnorm(4), fixture$store)
  first <- events_of(run())
  expect_identical(.Random.seed, before)
  second <- events_of(run())
  expect_identical(second$events, "hit")
  expect_identical(second$value, first$value)
  expect_identical(.Random.seed, before)
  expect_error(events_of(tarshare_run({ stats::rnorm(1); stop("failed") }, fixture$store)),
               "failed")
  expect_identical(.Random.seed, before)
})

# stored values cannot contain live resources
for_each_store(function(fixture) {
  store <- fixture$store
  expect_error(events_of(tarshare_run(new.env(), store)), "self-contained")
  expect_error(events_of(tarshare_run(list(e = new.env()), store)), "self-contained")
  expect_error(events_of(tarshare_run(as.expression(list(new.env(parent = emptyenv()))), store)),
               "self-contained")
  expect_error(events_of(tarshare_run(as.call(list(quote(identity), new.env(parent = emptyenv()))),
                                      store)), "self-contained")
})

# steps run once per key and are deleted at publication
for_each_store(function(fixture) {
  log <- file.path(fixture$root, "effects")
  run <- function() {
    tarshare_run({
      a <- tarshare_step("a", { cat("a\n", file = log, append = TRUE); 1L })
      a + tarshare_step("b", 2L)
    }, fixture$store)
  }
  expect_identical(events_of(run())$value, 3L)
  expect_identical(events_of(run())$events, "hit")
  expect_identical(count_lines(log), 1L)
  expect_error(tarshare_step("x", 1), "inside tarshare_run")
})

# two results with equal bytes share one object
for_each_store(function(fixture) {
  events_of(tarshare_run(1L + 1L, fixture$store))
  events_of(tarshare_run(2L, fixture$store))
  refs <- tarshare_references(fixture$store)
  expect_identical(length(unique(refs$key)), 2L)
  expect_identical(length(unique(refs$object)), 1L)
})

# mirrored file results canonicalize by object ID across distinct client mirrors
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  a <- fixture$store
  b <- client_of(fixture, "mirror-b")
  on.exit(tarshare_disconnect(b), add = TRUE, after = FALSE)
  produce <- function() {
    out <- tarshare_path("data.txt")
    writeLines(c("alpha", "beta"), out)
    out
  }
  path_a <- events_of(tarshare_run(produce(), a, format = "file"))$value
  path_b <- events_of(tarshare_run(produce(), b, format = "file"))$value
  expect_false(identical(path_a, path_b))
  upstream <- path_a
  first <- events_of(tarshare_run(paste(readLines(upstream), collapse = ","), a))
  expect_identical(first$events, "compute")
  expect_identical(first$value, "alpha,beta")
  upstream <- path_b
  second <- events_of(tarshare_run(paste(readLines(upstream), collapse = ","), b))
  expect_identical(second$events, "hit")
  expect_identical(second$value, "alpha,beta")
})()
