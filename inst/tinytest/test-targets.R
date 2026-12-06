library(tarshare)

tarshare_test_project <- function(shared, name = "result", input = 3L,
                                context = quote(list())) {
  project <- tempfile("tarshare-project-")
  dir.create(project)
  tarshare_test_write_project(project, shared, name, input, context)
  project
}

tarshare_test_write_script <- function(project, pipeline) {
  dput(pipeline, file = file.path(project, "_targets.R"))
}

tarshare_test_write_project <- function(project, shared, name = "result", input = 3L,
                                      context = quote(list())) {
  pipeline <- bquote({
    shared <- tarshare::tarshare_connect(path = .(shared))
    record <- function(x) {
      cat("run\n", file = "calls.log", append = TRUE)
      x * 2L
    }

    list(
      targets::tar_target(input, .(input)),
      tarshare::tar_shared(.(as.name(name)), record(input), shared,
        branch_context = .(context), packages = character())
    )
  })
  tarshare_test_write_script(project, pipeline)
}

tarshare_test_make <- function(project) {
  old <- setwd(project)
  on.exit(setwd(old))
  targets::tar_make(
    callr_function = NULL, reporter = "silent",
    envir = new.env(parent = baseenv())
  )
}

tarshare_test_read <- function(project, name) {
  targets::tar_read_raw(name, store = file.path(project, "_targets"))
}

tarshare_test_calls <- function(project) {
  path <- file.path(project, "calls.log")
  if (file.exists(path)) length(readLines(path)) else 0L
}

tarshare_test_write_branches <- function(project, shared, name, values) {
  pipeline <- bquote({
    shared <- tarshare::tarshare_connect(path = .(shared))
    record <- function(x) {
      cat(x, "\n", file = "calls.log", append = TRUE)
      x * 2L
    }

    list(
      targets::tar_target(input, .(values)),
      tarshare::tar_shared(.(as.name(name)), record(input), shared,
        pattern = map(input), packages = character())
    )
  })
  tarshare_test_write_script(project, pipeline)
}

# independent stores and renamed targets reuse a computation
(function() {
  shared <- tempfile("tarshare-shared-")
  first <- tarshare_test_project(shared)
  second <- tarshare_test_project(shared, name = "renamed")
  on.exit(unlink(c(shared, first, second), recursive = TRUE))

  tarshare_test_make(first)
  tarshare_test_make(second)
  expect_identical(tarshare_test_read(first, "result"), 6L)
  expect_identical(tarshare_test_read(second, "renamed"), 6L)
  expect_identical(tarshare_test_calls(first), 1L)
  expect_identical(tarshare_test_calls(second), 0L)

  tarshare_test_make(second)
  progress <- targets::tar_progress(store = file.path(second, "_targets"))
  expect_identical(progress$progress[progress$name == "renamed"], "skipped")
  expect_identical(tarshare_test_calls(second), 0L)
})()

# changed upstream values miss and reverting recovers shared results
(function() {
  shared <- tempfile("tarshare-shared-")
  project <- tarshare_test_project(shared)
  on.exit(unlink(c(shared, project), recursive = TRUE))

  tarshare_test_make(project)
  tarshare_test_write_project(project, shared, input = 4L)
  tarshare_test_make(project)
  expect_identical(tarshare_test_read(project, "result"), 8L)
  expect_identical(tarshare_test_calls(project), 2L)

  tarshare_test_write_project(project, shared, input = 3L)
  tarshare_test_make(project)
  expect_identical(tarshare_test_read(project, "result"), 6L)
  expect_identical(tarshare_test_calls(project), 2L)
})()

# runtime context remains a targets dependency
(function() {
  shared <- tempfile("tarshare-shared-")
  project <- tempfile("tarshare-project-")
  dir.create(project)
  on.exit(unlink(c(shared, project), recursive = TRUE))
  write_project <- function(revision) {
    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(shared))
      record <- function() {
        cat("run\n", file = "calls.log", append = TRUE)
        7L
      }

      list(
        targets::tar_target(revision, .(revision)),
        tarshare::tar_shared(result, record(), shared,
          branch_context = list(release = revision), packages = character())
      )
    })
    tarshare_test_write_script(project, pipeline)
  }

  write_project("alpha")
  tarshare_test_make(project)
  write_project("beta")
  tarshare_test_make(project)
  expect_identical(tarshare_test_calls(project), 2L)
  expect_identical(tarshare_test_read(project, "result"), 7L)
})()

# dynamic branches reuse their effective input values across stores
(function() {
  shared <- tempfile("tarshare-shared-")
  first <- tempfile("tarshare-project-")
  second <- tempfile("tarshare-project-")
  dir.create(first)
  dir.create(second)
  on.exit(unlink(c(shared, first, second), recursive = TRUE))
  tarshare_test_write_branches(first, shared, "result", c(2L, 3L))
  tarshare_test_write_branches(second, shared, "renamed", c(3L, 4L))
  tarshare_test_make(first)
  tarshare_test_make(second)
  expect_identical(unname(tarshare_test_read(first, "result")), c(4L, 6L))
  expect_identical(unname(tarshare_test_read(second, "renamed")), c(6L, 8L))
  expect_identical(tarshare_test_calls(first), 2L)
  expect_identical(tarshare_test_calls(second), 1L)
})()

# default tar_make subprocesses share dynamic results
(function() {
  shared <- tempfile("tarshare-shared-")
  first <- tempfile("tarshare-project-")
  second <- tempfile("tarshare-project-")
  dir.create(first)
  dir.create(second)
  on.exit(unlink(c(shared, first, second), recursive = TRUE))
  tarshare_test_write_branches(first, shared, "result", c(2L, 3L))
  tarshare_test_write_branches(second, shared, "renamed", c(3L, 4L))
  run_subprocess <- function(project) {
    old <- setwd(project)
    on.exit(setwd(old))
    targets::tar_make(reporter = "silent")
  }

  run_subprocess(first)
  run_subprocess(second)
  expect_identical(unname(tarshare_test_read(first, "result")), c(4L, 6L))
  expect_identical(unname(tarshare_test_read(second, "renamed")), c(6L, 8L))
  expect_identical(tarshare_test_calls(first), 2L)
  expect_identical(tarshare_test_calls(second), 1L)
})()

# replicate context gives distinct reproducible branch RNG streams
(function() {
  shared <- tempfile("tarshare-shared-")
  first <- tempfile("tarshare-project-")
  second <- tempfile("tarshare-project-")
  dir.create(first)
  dir.create(second)
  on.exit(unlink(c(shared, first, second), recursive = TRUE))
  write_project <- function(project, name) {
    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(shared))
      draw <- function() {
        cat("run\n", file = "calls.log", append = TRUE)
        stats::runif(1)
      }

      list(
        targets::tar_target(replicate_id, 1:3),
        tarshare::tar_shared(.(as.name(name)), draw(), shared,
          pattern = map(replicate_id),
          branch_context = list(replicate = replicate_id),
          packages = character())
      )
    })
    tarshare_test_write_script(project, pipeline)
  }

  write_project(first, "result")
  write_project(second, "renamed")
  tarshare_test_make(first)
  tarshare_test_make(second)
  values <- unname(tarshare_test_read(first, "result"))
  expect_length(unique(values), 3L)
  expect_identical(unname(tarshare_test_read(second, "renamed")), values)
  expect_identical(tarshare_test_calls(first), 3L)
  expect_identical(tarshare_test_calls(second), 0L)
})()

# the raw factory preserves runtime context and seed expressions
(function() {
  shared <- tempfile("tarshare-shared-")
  project <- tempfile("tarshare-project-")
  dir.create(project)
  on.exit(unlink(c(shared, project), recursive = TRUE))
  pipeline <- bquote({
    shared <- tarshare::tarshare_connect(path = .(shared))
    list(
      targets::tar_target(input, 1:2),
      tarshare::tar_shared_raw(
        "result", quote(input * 2L), shared, pattern = quote(map(input)),
        branch_context = quote(list(replicate = input)), seed = quote(input),
        packages = character()
      )
    )
  })
  tarshare_test_write_script(project, pipeline)


  tarshare_test_make(project)
  expect_identical(unname(tarshare_test_read(project, "result")), c(2L, 4L))
})()

# file targets reuse complete shared-owned bundles across stores
(function() {
  shared <- tempfile("tarshare-shared-")
  first <- tempfile("tarshare-project-")
  second <- tempfile("tarshare-project-")
  dir.create(first)
  dir.create(second)
  on.exit(unlink(c(shared, first, second), recursive = TRUE))
  write_project <- function(project, name) {
    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(shared))
      write_bundle <- function(x) {
        cat("run\n", file = "calls.log", append = TRUE)
        paths <- c(tarshare::tarshare_path("data.txt"),
                   tarshare::tarshare_path("nested/metadata.txt"))
        writeLines(as.character(x), paths[1])
        writeLines("metadata", paths[2])
        paths
      }

      list(
        targets::tar_target(input, 3L),
        tarshare::tar_shared(.(as.name(name)), write_bundle(input), shared,
          format = "file", packages = character())
      )
    })
    tarshare_test_write_script(project, pipeline)
  }

  write_project(first, "result")
  write_project(second, "renamed")
  tarshare_test_make(first)
  paths <- tarshare_test_read(first, "result")
  expect_length(paths, 2L)
  expect_true(all(file.exists(paths)))
  expect_identical(readLines(paths[1]), "3")
  expect_identical(readLines(paths[2]), "metadata")

  unlink(file.path(first, "_targets"), recursive = TRUE)
  expect_true(all(file.exists(paths)))
  tarshare_test_make(second)
  expect_identical(tarshare_test_read(second, "renamed"), paths)
  expect_identical(tarshare_test_calls(first), 1L)
  expect_identical(tarshare_test_calls(second), 0L)
})()

tarshare_test_file_identity_branches <- function(iteration) {
  shared <- tempfile("tarshare-shared-")
  first <- tempfile("tarshare-project-")
  second <- tempfile("tarshare-project-")
  dir.create(first)
  dir.create(second)
  on.exit(unlink(c(shared, first, second), recursive = TRUE))
  first_paths <- c("input-one.txt", "input-two.txt")
  second_paths <- c("relocated-one.txt", "relocated-two.txt")
  contents <- c("first", "second")
  for (i in seq_along(contents)) {
    writeLines(contents[i], file.path(first, first_paths[i]))
    writeLines(contents[i], file.path(second, second_paths[i]))
  }
  write_project <- function(project, name, paths, ids) {
    # The constructor is a symbol; each file input is an R call.
    files <- lapply(seq_along(paths), function(i) {
      bquote(tarshare::tarshare_file(.(paths[i]), id = .(ids[i])))
    })
    constructor <- as.name(if (identical(iteration, "list")) "list" else "c")
    inputs <- as.call(c(list(constructor), files))

    pipeline <- bquote({
      shared <- tarshare::tarshare_connect(path = .(shared))
      read_input <- function(path) {
        stopifnot(inherits(path, "tarshare_file"),
                  length(attr(path, "tarshare_id")) == length(path))
        cat("run\n", file = "calls.log", append = TRUE)
        readLines(path)
      }

      list(
        targets::tar_target(inputs, .(inputs), iteration = .(iteration)),
        tarshare::tar_shared(.(as.name(name)), read_input(inputs), shared,
          pattern = map(inputs), iteration = "list", packages = character())
      )
    })
    tarshare_test_write_script(project, pipeline)
  }

  ids <- c("immutable:first", "immutable:second")
  write_project(first, "result", first_paths, ids)
  write_project(second, "renamed", second_paths, ids)
  tarshare_test_make(first)
  tarshare_test_make(second)
  expect_identical(unname(tarshare_test_read(first, "result")), as.list(contents))
  expect_identical(unname(tarshare_test_read(second, "renamed")), as.list(contents))
  expect_identical(tarshare_test_calls(first), 2L)
  expect_identical(tarshare_test_calls(second), 0L)

  writeLines("first-updated", file.path(second, second_paths[1]))
  write_project(second, "renamed", second_paths,
                c("immutable:first-updated", "immutable:second"))
  tarshare_test_make(second)
  expect_identical(unname(tarshare_test_read(second, "renamed")),
                   list("first-updated", "second"))
  expect_identical(tarshare_test_calls(second), 1L)
}

# list branches preserve file identities across relocation and updates
(function() {
  tarshare_test_file_identity_branches("list")
})()

# vector branches preserve file identities across relocation and updates
(function() {
  tarshare_test_file_identity_branches("vector")
})()
