source("helper-tarshare.R")

# Two owners pin one result independently; collection removes a result only
# when no owner pins it, and an object only when nothing refers to it.
for_each_store(function(fixture) {
  store <- fixture$store
  produce <- function() {
    file <- tarshare_path("data.txt")
    writeLines("payload", file)
    file
  }
  run <- function(owner, generation = 1L) suppressMessages(tarshare_run(
    produce(), store, format = "file", owner = owner, context = generation))
  first <- run("store-a")
  second <- run("store-b")
  expect_identical(first, second)
  refs <- tarshare_references(store)
  expect_identical(sort(refs$owner), c("store-a", "store-b"))
  expect_length(unique(refs$key), 1L)
  tarshare_release(store, "store-a")
  tarshare_collect(store)
  expect_identical(tarshare_references(store)$owner, "store-b")
  history <- run("store-b", 2L)
  expect_identical(history, first)
  expect_length(tarshare_references(store)$key, 2L)
  key <- refs$key[[1L]]
  expect_identical(tarshare_retain(store, key, "reader"), 1L)
  expect_identical(tarshare_retain(store, strrep("0", 64L), "reader"), 1L)
  tarshare_release(store, "store-b")
  tarshare_collect(store)
  expect_identical(tarshare_references(store)$owner, "reader")
  tarshare_release(store, "reader", keys = key)
  tarshare_collect(store)
  expect_identical(nrow(tarshare_references(store)), 0L)
  expect_identical(tarshare:::tarshare_rpc(store, "stat", list(hash = refs$object[[1L]]))$chunks, 0L)
})

# an upload that never reaches publication leaves an object only its
# connection holds; after the connection closes, collection removes it
for_each_store(function(fixture) {
  store <- fixture$store
  file <- tempfile()
  writeLines("orphan", file)
  object <- tarshare:::tarshare_upload(store, file)
  stat <- function() tarshare:::tarshare_rpc(store, "stat", list(hash = object))$chunks
  tarshare_collect(store)
  expect_identical(stat(), 1L)
  tarshare_disconnect(store)
  tarshare_collect(store)
  expect_identical(stat(), 0L)
  expect_identical(suppressMessages(tarshare_run(42L, store)), 42L)
})

# Native callbacks copy rather than move and reject missing keys.
for_each_store(function(fixture) {
  store <- fixture$store
  root <- fixture$root
  input <- file.path(root, "bundle")
  dir.create(input)
  dir.create(file.path(input, "empty"))
  writeLines("payload", file.path(input, "data.txt"))
  writeLines("index", file.path(input, "data.idx"))
  local_store <- file.path(root, "_targets")
  dir.create(local_store)
  old <- setwd(root)
  on.exit(setwd(old))
  tarshare_cas_upload("native-one", input, store)
  expect_true(dir.exists(input))
  expect_true(tarshare_cas_exists("native-one", store))
  expect_false(tarshare_cas_exists("absent", store))
  expect_identical(tarshare_cas_list(c("absent", "native-one"), store), "native-one")
  output <- file.path(root, "download")
  tarshare_cas_download("native-one", output, store)
  expect_identical(readLines(file.path(output, "data.txt")), "payload")
  expect_true(file.exists(file.path(output, "data.idx")))
  expect_true(dir.exists(file.path(output, "empty")))
  expect_error(tarshare_cas_download("absent", tempfile(), store), "Missing content key")
  expect_error(tarshare_cas_download("native-one", output, store), "already exists")
  expect_identical(unique(tarshare_references(store)$owner), tarshare_owner(local_store))
})

# Exercise both the public adapter and a native CAS backend that moves its inputs.
(function() {
  roots <- character()
  on.exit(unlink(roots, recursive = TRUE))
  # The stores read below are built here, so their CAS code is trusted.
  ask <- Sys.getenv("TAR_ASK", unset = NA)
  Sys.setenv(TAR_ASK = "false")
  on.exit(if (is.na(ask)) Sys.unsetenv("TAR_ASK") else Sys.setenv(TAR_ASK = ask), add = TRUE)
  for (backend in c("shared", "moving")) {
    root <- tempfile("tarshare-cas-pipeline-")
    roots <- c(roots, root)
    dir.create(root)
    store_path <- file.path(root, "shared")
    script <- file.path(root, "_targets.R")
    counter <- file.path(root, "counter")
    native_path <- file.path(root, "native")
    repository <- if (backend == "shared") {
      quote(tarshare::tarshare_repository(shared))
    } else {
      bquote(targets::tar_repository_cas_local(.(native_path)))
    }
    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(store_path))
      counter <- .(counter)
      make_bundle <- function() {
        cat("computed\n", file = counter, append = TRUE)
        writeLines("data", tarshare::tarshare_path("data.txt"))
        writeLines("sidecar", tarshare::tarshare_path("data.idx"))
        tarshare::tarshare_path()
      }

      list(tarshare::tar_shared(
        result, make_bundle(), shared, format = "file",
        repository = .(repository), packages = character()
      ))
    })
    dput(pipeline, file = script)
    run <- function(store) targets::tar_make(script = script, store = store,
      callr_function = NULL, reporter = "silent", envir = new.env(parent = baseenv()))
    a <- file.path(root, "store-a")
    b <- file.path(root, "store-b")
    run(a)
    run(b)
    expect_identical(readLines(counter), "computed")
    for (store in c(a, b)) {
      path <- targets::tar_read_raw("result", store = store)
      expect_identical(readLines(file.path(path, "data.txt")), "data")
      expect_identical(readLines(file.path(path, "data.idx")), "sidecar")
    }
    shared <- tarshare_connect(path = store_path)
    refs <- tarshare_references(shared)
    expect_true(all(c(tarshare_owner(a), tarshare_owner(b)) %in% refs$owner))
    tarshare_release(shared, tarshare_owner(a))
    tarshare_collect(shared)
    expect_true(tarshare_owner(b) %in% tarshare_references(shared)$owner)
    tarshare_disconnect(shared)
  }
})()

# Copying a subset to a moving backend cannot silently drop an unreturned sidecar.
for_each_store(function(fixture) {
  produce <- function() {
    path <- tarshare_path("data.txt")
    writeLines("data", path)
    writeLines("sidecar", paste0(path, ".idx"))
    path
  }
  expect_error(suppressMessages(tarshare_run(produce(), fixture$store, format = "file",
    localize = TRUE)), "every sidecar")
})
