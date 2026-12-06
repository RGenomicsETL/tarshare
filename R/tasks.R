#' Durable task calls
#'
#' `tarshare_spawn()` queues a call of a named handler with an R value as
#' input. `tarshare_worker()` takes queued calls whose handler names it knows,
#' runs each under a lease bound to its store connection and publishes the
#' result. A call whose worker dies returns to the queue and resumes from its
#' recorded [tarshare_step()] values; each call runs at most `max_attempts`
#' times. `tarshare_await()` waits for the result.
#'
#' A call is keyed by `id`, or by its handler name and input. Spawning the
#' same key again returns the existing call; spawning a key that exists with
#' another handler or input signals `tarshare_spawn_conflict`.
#'
#' @param store A [tarshare_connect()] description.
#' @param name Handler name.
#' @param input R value passed to the handler.
#' @param id Optional call key; any string.
#' @param max_attempts Number of times the call may start.
#' @param owner Owner which retains the call and its result.
#' @return `tarshare_spawn()` returns the call key.
#' @name tarshare_tasks
#' @export
tarshare_spawn <- function(store, name, input = NULL, id = NULL, max_attempts = 3L,
                           owner = tarshare_owner()) {
  tarshare_store_check(store)
  tarshare_string(name, "name")
  tarshare_string(owner, "owner")
  if (!is.numeric(max_attempts) || length(max_attempts) != 1L || is.na(max_attempts) ||
      max_attempts < 1) {
    stop("max_attempts must be a positive number.", call. = FALSE)
  }
  tarshare_assert_value(input)
  object <- tarshare_store_value(store, list(schema = 1L, format = "rds", value = input))
  key <- if (is.null(id)) {
    digest::digest(list("call", name, object), algo = "sha256")
  } else {
    tarshare_string(id, "id")
    digest::digest(list("call", id), algo = "sha256")
  }
  tarshare_rpc(store, "spawn", list(key = key, name = name, object = object,
                                    owner = owner, max_attempts = as.integer(max_attempts)))
  key
}

#' @rdname tarshare_tasks
#' @param handlers Named list of functions; each takes the call input.
#' @param calls Stop after this many calls.
#' @param idle Stop after this many seconds without a queued call.
#' @return `tarshare_worker()` returns the number of calls it ran, invisibly.
#' @export
tarshare_worker <- function(store, handlers, calls = Inf, idle = Inf) {
  tarshare_store_check(store)
  if (!is.list(handlers) || !length(handlers) || is.null(names(handlers)) ||
      any(!nzchar(names(handlers))) || !all(vapply(handlers, is.function, logical(1)))) {
    stop("handlers must be a named list of functions.", call. = FALSE)
  }
  tarshare_seconds(idle, "idle")
  ran <- 0L
  waited <- 0
  while (ran < calls) {
    call <- tarshare_rpc(store, "take", list(names = I(names(handlers))))
    if (is.null(call)) {
      if (waited >= idle) break
      Sys.sleep(store$poll)
      waited <- waited + store$poll
      next
    }
    waited <- 0
    ran <- ran + 1L
    tarshare_worker_call(store, call, handlers[[call$name]])
  }
  invisible(ran)
}

tarshare_worker_call <- function(store, call, handler) {
  input <- tarshare_fetch(store, call$input)$record$value
  failure <- NULL
  value <- withCallingHandlers(
    tryCatch(
      tarshare_with_run(store, call$key, handler(input)),
      tarshare_lease_lost = function(condition) {
        failure <<- condition
        NULL
      },
      error = function(condition) {
        failure <<- condition
        NULL
      }
    ),
    tarshare_event = function(condition) NULL
  )
  if (inherits(failure, "tarshare_lease_lost")) return(invisible(NULL))
  if (is.null(failure)) {
    failure <- tryCatch({
      tarshare_assert_value(value)
      object <- tarshare_store_value(store, list(schema = 1L, format = "rds", value = value))
      tarshare_rpc(store, "publish", list(key = call$key, object = object, format = "rds",
                                          owner = NULL))
      NULL
    }, tarshare_lease_lost = function(condition) condition,
    error = function(condition) condition)
    if (is.null(failure) || inherits(failure, "tarshare_lease_lost")) {
      return(invisible(NULL))
    }
  }
  tryCatch(
    tarshare_rpc(store, "fail", list(key = call$key, error = conditionMessage(failure))),
    tarshare_lease_lost = function(condition) NULL
  )
  invisible(NULL)
}

#' @rdname tarshare_tasks
#' @param key Call key from `tarshare_spawn()`.
#' @param timeout Seconds to wait.
#' @return `tarshare_await()` returns the result value. It signals
#'   `tarshare_task_failed` for a failed or cancelled call and
#'   `tarshare_timeout` when `timeout` passes.
#' @export
tarshare_await <- function(store, key, timeout = Inf) {
  tarshare_store_check(store)
  tarshare_string(key, "key")
  tarshare_seconds(timeout, "timeout")
  start <- Sys.time()
  repeat {
    state <- tarshare_rpc(store, "call_state", list(key = key))
    if (identical(state$state, "completed")) {
      return(tarshare_fetch(store, state$object)$record$value)
    }
    if (state$state %in% c("failed", "cancelled", "unknown")) {
      tarshare_abort("tarshare_task_failed",
                     paste0("Call ", substr(key, 1L, 12L), " is ", state$state,
                            if (!is.null(state$error)) paste0(": ", state$error)),
                     state = state$state, error = state$error)
    }
    if (as.numeric(Sys.time() - start, units = "secs") >= timeout) {
      tarshare_abort("tarshare_timeout", "Timed out waiting for the call.")
    }
    Sys.sleep(store$poll)
  }
}

#' @rdname tarshare_tasks
#' @return `tarshare_calls()` returns a data frame of calls with their state,
#'   one of `queued`, `running`, `completed`, `failed` or `cancelled`.
#' @export
tarshare_calls <- function(store) {
  tarshare_store_check(store)
  calls <- tarshare_rpc(store, "calls")
  if (!length(calls)) {
    return(data.frame(key = character(), name = character(), state = character(),
                      attempts = integer(), max_attempts = integer(), error = character()))
  }
  calls <- as.data.frame(calls)
  if (is.null(calls$error)) calls$error <- NA_character_
  calls
}

#' @rdname tarshare_tasks
#' @return `tarshare_cancel()` returns the state of the call after
#'   cancelling. A queued or running call becomes `cancelled`; its worker
#'   loses the lease and cannot publish.
#' @export
tarshare_cancel <- function(store, key) {
  tarshare_store_check(store)
  tarshare_string(key, "key")
  tarshare_rpc(store, "cancel", list(key = key))
}
