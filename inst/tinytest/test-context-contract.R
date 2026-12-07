library(tarshare)

# Undeclared options are outside the key; declared options change it.
(function() {
  root <- tempfile("tarshare-context-")
  on.exit(unlink(root, recursive = TRUE))
  shared <- tarshare_connect(path = root)
  old <- options(tarshare.test.scale = 2L)
  on.exit(options(old), add = TRUE)
  run <- function() suppressMessages(tarshare_run(getOption("tarshare.test.scale"), shared))
  expect_identical(run(), 2L)
  options(tarshare.test.scale = 3L)
  expect_identical(run(), 2L)
  safe <- function() suppressMessages(tarshare_run(getOption("tarshare.test.scale"), shared,
    context = tarshare_context(options = "tarshare.test.scale")))
  expect_identical(safe(), 3L)
  options(tarshare.test.scale = 2L)
  expect_identical(safe(), 2L)
})()

# Equal output bytes are not an excuse to weaken action identity.
(function() {
  first <- tarshare:::tarshare_identity(quote(1L + 1L), baseenv())
  second <- tarshare:::tarshare_identity(quote(2L), baseenv())
  expect_false(identical(first$key, second$key))
  root <- tempfile("tarshare-dedup-")
  on.exit(unlink(root, recursive = TRUE))
  shared <- tarshare_connect(path = root)
  expect_identical(suppressMessages(tarshare_run(1L + 1L, shared)), 2L)
  expect_identical(suppressMessages(tarshare_run(2L, shared)), 2L)
  refs <- tarshare_references(shared)
  expect_identical(length(unique(refs$key)), 2L)
  expect_identical(length(unique(refs$object)), 1L)
})()

# Context is resolved when the target is declared, even when the command reads ambient state.
(function() {
  root <- tempfile("tarshare-eager-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  script <- file.path(root, "_targets.R")
  pipeline <- bquote({
    shared <- tarshare::tarshare_connect(path = .(file.path(root, "shared")))
    list(tarshare::tar_shared(
      result, getOption("tarshare.test.scale"), shared,
      context = list(scale = getOption("tarshare.test.scale")),
      packages = character()
    ))
  })
  dput(pipeline, file = script)
  old <- options(tarshare.test.scale = 2L)
  on.exit(options(old), add = TRUE)
  run <- function(store) targets::tar_make(script = script, store = store,
    callr_function = NULL, reporter = "silent", envir = new.env(parent = baseenv()))
  a <- file.path(root, "a")
  b <- file.path(root, "b")
  run(a)
  expect_identical(targets::tar_read_raw("result", store = a), 2L)
  options(tarshare.test.scale = 3L)
  run(a)
  expect_identical(targets::tar_read_raw("result", store = a), 3L)
  run(b)
  expect_identical(targets::tar_read_raw("result", store = b), 3L)
  options(tarshare.test.scale = 2L)
  run(a)
  expect_identical(targets::tar_read_raw("result", store = a), 2L)
})()

# Replacing resource bytes without changing the path/version invalidates both stores.
(function() {
  root <- tempfile("tarshare-resource-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  resource <- file.path(root, "model-or-executable")
  script <- file.path(root, "_targets.R")
  pipeline <- bquote({
    resource <- .(resource)
    shared <- tarshare::tarshare_connect(path = .(file.path(root, "shared")))
    list(tarshare::tar_shared(
      result, readLines(resource), shared,
      context = tarshare::tarshare_context(
        version = "unchanged", files = list(tool = resource)
      ),
      packages = character()
    ))
  })
  dput(pipeline, file = script)
  run <- function(store) targets::tar_make(script = script, store = store,
    callr_function = NULL, reporter = "silent", envir = new.env(parent = baseenv()))
  a <- file.path(root, "a")
  b <- file.path(root, "b")
  writeLines("version one", resource)
  run(a)
  expect_identical(targets::tar_read_raw("result", store = a), "version one")
  writeLines("version two", resource)
  run(a)
  run(b)
  expect_identical(targets::tar_read_raw("result", store = a), "version two")
  expect_identical(targets::tar_read_raw("result", store = b), "version two")
  expect_error(tarshare_context(state = new.env()), "live environments")
  shared <- tarshare_connect(path = file.path(root, "shared"))
  expect_error(tar_shared_raw("x", quote(1L), shared,
    context = quote(list(x = upstream))), "branch_context")
})()

# Explicit method snapshots participate; IDs avoid reading already identified files.
(function() {
  one <- function(x) unclass(x) + 1L
  two <- function(x) unclass(x) + 2L
  a <- tarshare_context(method = one)
  b <- tarshare_context(method = two)
  expect_false(identical(tarshare:::tarshare_identity(quote(NULL), baseenv(), a)$key,
                         tarshare:::tarshare_identity(quote(NULL), baseenv(), b)$key))
  descriptor <- tarshare_file(tempfile(), id = "immutable:not-localized")
  expect_identical(tarshare_context(files = list(model = descriptor))$files$model, descriptor)
})()
