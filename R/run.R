#' Run a command once per key across processes
#'
#' Computes the key of `command`: its code, the values and helper functions it
#' refers to, package identities, the declared `context`, the `format` and
#' the `seed`. A published result for the key is delivered without running
#' anything. Otherwise this process takes the lease on the key, runs the
#' command and publishes the result; other processes asking for the same key
#' wait and then read it. The lease belongs to this process's store
#' connection: if the process dies, the server releases the lease and another
#' process takes over, replaying any [tarshare_step()] already recorded.
#'
#' The command runs with the random seed derived from `seed`; the caller's
#' random number state is restored afterwards.
#'
#' @param command Expression to run.
#' @param store A [tarshare_connect()] description.
#' @param format `"rds"` for an R value, or `"file"` for files written under
#'   [tarshare_path()] and returned as paths.
#' @param context A [tarshare_context()] snapshot that belongs in the key.
#' @param seed Integer seed which belongs in the key.
#' @param packages Packages whose identities belong in the key in addition to
#'   those the command refers to.
#' @param owner Owner which retains the result; see [tarshare_retain()].
#' @param localize For `"file"`, copy delivered files out of the mirror.
#' @return The value, or for `"file"` the delivered paths.
#' @export
tarshare_run <- function(command, store, format = "rds", context = list(), seed = 0L,
                         packages = character(), owner = tarshare_owner(),
                         localize = FALSE) {
  expr <- substitute(command)
  envir <- parent.frame()
  tarshare_store_check(store)
  format <- match.arg(format, c("rds", "file"))
  tarshare_string(owner, "owner")
  tarshare_flag(localize, "localize")
  identity <- tarshare_identity(expr, envir, list(format = format, context = context),
                                seed, packages)
  tarshare_run_key(store, identity$key, format, owner, localize, function(stage) {
    tarshare_compute(expr, envir, identity$seed, stage, format)
  })
}

# Claim, then either deliver the published result, wait for the holder, or
# run `compute` under the lease and publish its result.
tarshare_run_key <- function(store, key, format, owner, localize, compute) {
  repeat {
    claim <- tarshare_rpc(store, "claim", list(key = key, owner = owner))
    if (identical(claim$state, "published")) {
      if (!identical(claim$format, format)) {
        tarshare_storage_error("A published result has a different format.")
      }
      tarshare_event("hit", key)
      return(tarshare_deliver(store, tarshare_fetch(store, claim$object), localize))
    }
    if (identical(claim$state, "leased")) break
    Sys.sleep(store$poll)
  }
  published <- FALSE
  on.exit(if (!published) {
    try(tarshare_rpc(store, "abandon", list(key = key)), silent = TRUE)
  }, add = TRUE)
  stage <- tempfile("tarshare-run-")
  tarshare_mkdir(file.path(stage, "files"))
  on.exit(unlink(stage, recursive = TRUE), add = TRUE)
  tarshare_event("compute", key)
  value <- tarshare_with_run(store, key, compute(stage))
  record <- list(schema = 1L, format = format)
  if (format %in% c("file", "native")) {
    record$bundle <- tarshare_bundle(value, file.path(stage, "files"))
  } else {
    tarshare_assert_value(value)
    record$value <- value
  }
  file <- tarshare_object_write(record, file.path(stage, "files"))
  on.exit(unlink(file), add = TRUE)
  object <- tarshare_upload(store, file)
  winner <- tarshare_rpc(store, "publish",
                         list(key = key, object = object, format = format, owner = owner))
  published <- TRUE
  local <- if (identical(winner$object, object)) file
  tarshare_deliver(store, tarshare_fetch(store, winner$object, local), localize)
}

tarshare_runtime <- new.env(parent = emptyenv())

tarshare_with_run <- function(store, key, code) {
  previous <- tarshare_runtime$run
  tarshare_runtime$run <- list(store = store, key = key)
  on.exit(tarshare_runtime$run <- previous, add = TRUE)
  code
}

#' Record a durable step
#'
#' Inside a command run by [tarshare_run()] or a task handler, evaluates `expr`
#' once per `name` and records its self-contained R value in the store. If the
#' process dies and another process takes over the key, the recorded value is
#' returned without evaluating `expr` again. Steps of one key are deleted when
#' its result is published.
#'
#' Do not return temporary staging paths from [tarshare_path()] as step values:
#' staging directories belong to the running process and vanish on crash.
#'
#' A step needs the lease of its key: if the lease was lost, for example to a
#' cancellation, `tarshare_step()` signals a `tarshare_lease_lost` error.
#'
#' @param name Step name, unique within the command.
#' @param expr Expression to evaluate.
#' @return The value of `expr`, live or recorded.
#' @export
tarshare_step <- function(name, expr) {
  tarshare_string(name, "name")
  run <- tarshare_runtime$run
  if (is.null(run)) {
    stop("tarshare_step() must run inside tarshare_run() or a task handler.", call. = FALSE)
  }
  recorded <- tarshare_rpc(run$store, "step_begin", list(key = run$key, name = name))
  if (!is.null(recorded$object)) {
    return(tarshare_fetch(run$store, recorded$object)$record$value)
  }
  value <- expr
  tarshare_assert_value(value)
  object <- tarshare_store_value(run$store, list(schema = 1L, format = "rds", value = value))
  winner <- tarshare_rpc(run$store, "step_record",
                         list(key = run$key, name = name, object = object))
  if (identical(winner$object, object)) return(value)
  tarshare_fetch(run$store, winner$object)$record$value
}

tarshare_compute <- function(expr, envir, seed, stage, format) {
  previous <- tarshare_runtime$current
  tarshare_runtime$current <- list(path = file.path(stage, "files"), format = format)
  on.exit(tarshare_runtime$current <- previous, add = TRUE)
  kind <- RNGkind()
  had_seed <- exists(".Random.seed", envir = globalenv(), inherits = FALSE)
  old_seed <- if (had_seed) get(".Random.seed", envir = globalenv()) else NULL
  on.exit({
    do.call(RNGkind, as.list(kind))
    if (had_seed) {
      assign(".Random.seed", old_seed, envir = globalenv())
    } else if (exists(".Random.seed", envir = globalenv(), inherits = FALSE)) {
      rm(list = ".Random.seed", envir = globalenv())
    }
  }, add = TRUE)
  set.seed(seed, kind = "L'Ecuyer-CMRG", normal.kind = "Inversion", sample.kind = "Rejection")
  eval(expr, envir = envir)
}

tarshare_assert_value <- function(value) {
  if (missing(value)) return(invisible(NULL))
  if (tarshare_is_live(value) || is.function(value)) {
    stop("Stored values must be self-contained, not live resources or functions.",
         call. = FALSE)
  }
  if (isS4(value)) {
    for (name in methods::slotNames(value)) {
      tarshare_assert_value(methods::slot(value, name))
    }
  } else if (tarshare_is_container(value)) {
    invisible(lapply(as.list.default(value), tarshare_assert_value))
  }
  for (attribute in attributes(value)) {
    tarshare_assert_value(attribute)
  }
  invisible(NULL)
}
