library(tarshare)

# Native CAS plus unchanged metadata needs no shared store for compatible pipelines.
(function() {
  env <- new.env()
  source(system.file("examples", "native-cas-metadata.R", package = "tarshare"), local = env)
  result <- env$native_cas_metadata_example()
  on.exit(unlink(result$root, recursive = TRUE))
  expect_identical(result$computations, 1L)
})()

# Actual method dispatch changes invalidate an existing store and a fresh store.
(function() {
  root <- tempfile("tarshare-method-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  script <- file.path(root, "_targets.R")
  write <- function(offset) {
    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(file.path(root, "shared")))
      calculate <- function(x) UseMethod("calculate")
      calculate.item <- function(x) unclass(x) + .(offset)
      list(tarshare::tar_shared(
        result, calculate(structure(1L, class = "item")), shared,
        context = tarshare::tarshare_context(method = calculate.item),
        packages = character()
      ))
    })
    dput(pipeline, file = script)
  }
  run <- function(store) targets::tar_make(script = script, store = store,
    callr_function = NULL, reporter = "silent", envir = new.env(parent = baseenv()))
  a <- file.path(root, "a")
  b <- file.path(root, "b")
  write(1L)
  run(a)
  expect_identical(targets::tar_read_raw("result", store = a), 2L)
  write(2L)
  run(a)
  run(b)
  expect_identical(targets::tar_read_raw("result", store = a), 3L)
  expect_identical(targets::tar_read_raw("result", store = b), 3L)
})()

# A failed upload never publishes a native record or moves the original input.
(function() {
  root <- tempfile("tarshare-partial-upload-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  shared <- tarshare_connect(path = file.path(root, "shared"))
  input <- file.path(root, "input")
  writeLines("complete", input)
  upload <- tarshare_cas_upload
  hook <- new.env(parent = environment(upload))
  hook$tarshare_copy_path <- function(from, to) {
    dir.create(dirname(to), recursive = TRUE, showWarnings = FALSE)
    writeLines("partial", to)
    stop("upload interrupted")
  }
  environment(upload) <- hook
  expect_error(upload("native", input, shared), "upload interrupted")
  expect_false(tarshare_cas_exists("native", shared))
  expect_identical(readLines(input), "complete")
  tarshare_cas_upload("native", input, shared)
  expect_true(tarshare_cas_exists("native", shared))
})()

# A store which imports native metadata retains its objects even when skipped.
(function() {
  root <- tempfile("tarshare-native-owners-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  # The stores read below are built here, so their CAS code is trusted.
  ask <- Sys.getenv("TAR_ASK", unset = NA)
  Sys.setenv(TAR_ASK = "false")
  on.exit(if (is.na(ask)) Sys.unsetenv("TAR_ASK") else Sys.setenv(TAR_ASK = ask), add = TRUE)
  script <- file.path(root, "_targets.R")
  path <- file.path(root, "shared")
  pipeline <- bquote({
    shared <- tarshare::tarshare_connect(path = .(path))
    list(targets::tar_target(
      result, 42L, repository = tarshare::tarshare_repository(shared)
    ))
  })
  dput(pipeline, file = script)
  run <- function(store) targets::tar_make(script = script, store = store,
    callr_function = NULL, reporter = "silent", envir = new.env(parent = baseenv()))
  a <- file.path(root, "a")
  b <- file.path(root, "b")
  run(a)
  dir.create(b)
  expect_true(file.copy(file.path(a, "meta"), b, recursive = TRUE))
  run(b)
  shared <- tarshare_connect(path = path)
  expect_true(tarshare_owner(b) %in% tarshare_references(shared)$owner)
  tarshare_release(shared, tarshare_owner(a))
  tarshare_collect(shared)
  expect_identical(unique(tarshare_references(shared)$owner), tarshare_owner(b))
  expect_identical(targets::tar_read_raw("result", store = b), 42L)
})()
