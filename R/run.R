#' Run a durable, content-addressed R computation
#'
#' Computes `expr` at most once per content key across processes and hosts. If a
#' published result already exists in `store`, returns it without re-running
#' `expr`. Otherwise claims a single-flight lease with a monotonic fencing epoch,
#' replays any completed [tarshare_step()] checkpoints, evaluates remaining
#' code under a deterministic RNG seed, uploads the result, and publishes it.
#'
#' If `expr` suspends via [tarshare_sleep()] or [tarshare_wait_signal()],
#' `tarshare_run()` releases its lease while waiting and resumes once woken
#' (until completion, cancellation, or `timeout`).
#'
#' @param expr R expression to compute (captured unevaluated).
#' @param store A [tarshare_connect()] store handle, [tarshare_serve()] object,
#'   URL/path, or `NULL` to use [tarshare_default_store()].
#' @param inputs Optional named list of explicit input values bound into the
#'   evaluation scope (NSE-safe; alpha-normalized under `profile = "portable"`).
#' @param format Result format: `"rds"` (default) or `"file"`.
#' @param owner Retention owner string; defaults to `store$owner`.
#' @param seed Optional integer RNG seed; `NULL` derives a deterministic seed
#'   from the key.
#' @param context Optional [tarshare_context()] object.
#' @param profile Key profile: `"portable"` (default) or `"strict"`.
#' @param key Optional explicit key string overriding content-hash derivation.
#' @param timeout Maximum seconds to wait for a busy/suspended run (default `Inf`).
#' @param poll Polling interval in seconds while waiting (default `0.05`).
#' @param parent Optional parent run key (defaults to active run key when nested).
#' @param env Evaluation environment for free variables (default `parent.frame()`).
#' @return The R value (`format = "rds"`) or character vector of materialized
#'   mirror paths (`format = "file"`).
#' @export
tarshare_run <- function(expr,
                         store = NULL,
                         inputs = NULL,
                         format = c("rds", "file"),
                         owner = NULL,
                         seed = NULL,
                         context = NULL,
                         profile = c("portable", "strict"),
                         key = NULL,
                         timeout = Inf,
                         poll = 0.05,
                         parent = NULL,
                         env = parent.frame()) {
  expr_sub <- substitute(expr)
  tarshare_run_expr(
    expr = expr_sub, store = store, inputs = inputs, format = format,
    owner = owner, seed = seed, context = context, profile = profile,
    key = key, timeout = timeout, poll = poll, parent = parent, env = env
  )
}

tarshare_run_expr <- function(expr,
                              store = NULL,
                              inputs = NULL,
                              format = c("rds", "file"),
                              owner = NULL,
                              seed = NULL,
                              context = NULL,
                              profile = c("portable", "strict"),
                              key = NULL,
                              timeout = Inf,
                              poll = 0.05,
                              parent = NULL,
                              env = parent.frame()) {
  format <- match.arg(format)
  profile <- match.arg(profile)
  tarshare_seconds(timeout, "timeout", allow_inf = TRUE)
  tarshare_seconds(poll, "poll", positive = TRUE)

  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)

  eff_owner <- if (!is.null(owner)) {
    tarshare_string(owner, "owner")
    owner
  } else {
    st$owner
  }

  active <- tarshare_active_run()
  parent_key <- if (!is.null(parent)) {
    if (inherits(parent, "tarshare_handle")) parent$key else as.character(parent)
  } else if (!is.null(active)) {
    active$key
  } else {
    NULL
  }

  if (is.null(key)) {
    key <- tarshare_key_expr(
      expr = expr, env = env, inputs = inputs, format = format,
      seed = seed, context = context, profile = profile
    )
  } else {
    tarshare_string(key, "key")
  }

  deadline <- if (is.finite(timeout)) Sys.time() + timeout else NULL
  eval_env <- tarshare_make_eval_env(env, inputs)
  run_seed <- tarshare_seed_from_key(key, explicit_seed = seed)

  repeat {
    claimed <- tarshare_store_call(st, "claim", list(
      key = key, format = format, owner = eff_owner, parent_key = parent_key
    ))
    state <- claimed$state

    if (identical(state, "published")) {
      tarshare_event("hit", key)
      tarshare_record_target_pin(key)
      return(tarshare_store_fetch_result(
        st, format = claimed$format %||% format,
        artifact_id = claimed$artifact_id,
        result_inline = claimed$result_inline,
        size_bytes = claimed$size_bytes
      ))
    }

    if (identical(state, "cancelled")) {
      tarshare_abort("tarshare_cancelled", paste("Run was cancelled:", key), key = key)
    }

    if (identical(state, "failed")) {
      tarshare_abort("tarshare_run_failed",
                     paste0("Run failed (", key, "): ", claimed$error_msg %||% "unknown error"),
                     key = key)
    }

    if (identical(state, "leased")) {
      tarshare_event("compute", key)
      exec <- tarshare_execute_leased(
        store = st, key = key, epoch = as.numeric(claimed$epoch),
        format = format, owner = eff_owner, run_seed = run_seed,
        fn = function() eval(expr, envir = eval_env)
      )
      if (identical(exec$status, "published")) {
        tarshare_record_target_pin(key)
        return(exec$value)
      }
      if (identical(exec$status, "suspended")) {
        # Lease cleanly released; loop and wait until woken (or timeout).
        if (!is.null(deadline) && Sys.time() >= deadline) {
          tarshare_abort("tarshare_timeout", paste("Timed out waiting on suspended run:", key), key = key)
        }
        sleep_s <- poll
        if (!is.null(exec$wake_at_ms)) {
          rem <- max(0, (as.numeric(exec$wake_at_ms) - tarshare_now_ms()) / 1000)
          sleep_s <- min(poll, max(0.005, rem))
        }
        Sys.sleep(sleep_s)
        next
      }
      if (identical(exec$status, "retry")) {
        # Epoch lost or transient conflict — re-claim cleanly!
        Sys.sleep(min(poll, 0.02))
        next
      }
    }

    # busy or suspended (another holder or timer/signal)
    if (!is.null(deadline) && Sys.time() >= deadline) {
      tarshare_abort("tarshare_timeout", paste("Timed out waiting for run:", key), key = key)
    }
    Sys.sleep(poll)
  }
}

tarshare_make_eval_env <- function(parent_env, inputs) {
  e <- new.env(parent = parent_env)
  if (!is.null(inputs) && length(inputs) > 0L) {
    for (nm in names(inputs)) {
      assign(nm, inputs[[nm]], envir = e)
    }
  }
  e
}

# Execute a leased run body with active run context, deterministic RNG,
# suspend/epoch-lost handling, artifact packing/upload, and put-if-absent publish.
tarshare_execute_leased <- function(store, key, epoch, format, owner, run_seed, fn,
                                    abandon_on_error = TRUE) {
  ctx <- new.env(parent = emptyenv())
  ctx$store <- store
  ctx$key <- key
  ctx$epoch <- epoch
  ctx$seq <- 0L
  ctx$format <- format
  ctx$in_step <- FALSE

  tarshare_push_run(ctx)
  on.exit(tarshare_pop_run(), add = TRUE)

  # Restore caller's RNG state on exit while giving every run reproducible RNG
  has_seed <- exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)
  old_seed <- if (has_seed) get(".Random.seed", envir = .GlobalEnv, inherits = FALSE) else NULL
  on.exit({
    if (has_seed) {
      assign(".Random.seed", old_seed, envir = .GlobalEnv)
    } else if (exists(".Random.seed", envir = .GlobalEnv, inherits = FALSE)) {
      rm(".Random.seed", envir = .GlobalEnv)
    }
  }, add = TRUE)
  set.seed(run_seed)

  released <- FALSE
  on.exit({
    if (!released && abandon_on_error) {
      try(tarshare_store_call(store, "abandon", list(key = key, epoch = epoch)), silent = TRUE)
    }
  }, add = TRUE)

  suspended_info <- NULL
  epoch_lost <- FALSE
  val <- tryCatch(
    fn(),
    tarshare_suspend = function(cnd) {
      suspended_info <<- cnd
      NULL
    },
    tarshare_epoch_lost = function(cnd) {
      epoch_lost <<- TRUE
      NULL
    }
  )

  if (!is.null(suspended_info)) {
    released <- TRUE
    tarshare_event("suspend", key)
    return(list(
      status = "suspended",
      wake_at_ms = suspended_info$wake_at_ms,
      wait_signal = suspended_info$wait_signal
    ))
  }
  if (epoch_lost) {
    released <- TRUE
    return(list(status = "retry"))
  }

  # Pack and upload artifact
  packed <- if (identical(format, "file")) {
    tarshare_pack_files(val)
  } else {
    tarshare_pack_rds(val, inline_max_bytes = store$inline_max_bytes)
  }
  if (!is.null(packed$file_path)) {
    on.exit(unlink(packed$file_path), add = TRUE)
  }

  tarshare_store_upload_artifact(store, packed)
  inline_b64 <- if (!is.null(packed$inline)) tarshare_base64_encode(packed$inline) else NULL

  pub <- tryCatch(
    tarshare_store_call(store, "publish", list(
      key = key,
      epoch = epoch,
      format = format,
      artifact_id = packed$artifact_id,
      result_inline = inline_b64,
      size_bytes = packed$size_bytes,
      owner = owner
    )),
    tarshare_epoch_lost = function(cnd) list(retry = TRUE)
  )
  released <- TRUE
  if (isTRUE(pub$retry)) return(list(status = "retry"))

  if (isTRUE(pub$won)) {
    tarshare_event("publish", key)
    if (identical(format, "file")) {
      # Materialize cleanly in mirror so local and remote callers get uniform mirror paths!
      paths <- tarshare_unpack_files(packed$file_path, packed$artifact_id, store$mirror)
      if (is.finite(store$mirror_max_bytes)) {
        try(tarshare_mirror_prune(store, max_bytes = store$mirror_max_bytes), silent = TRUE)
      }
      return(list(status = "published", value = paths))
    }
    return(list(status = "published", value = tarshare_restore_value(val)))
  }

  # Another writer won the put-if-absent race; fetch the canonical winner!
  tarshare_event("hit", key)
  winner_val <- tarshare_store_fetch_result(
    store, format = pub$format %||% format,
    artifact_id = pub$artifact_id,
    result_inline = pub$result_inline,
    size_bytes = pub$size_bytes
  )
  list(status = "published", value = winner_val)
}

#' Durable ordered checkpoint step inside a run
#'
#' Records an ordered step (`seq = 1, 2, ...`) in the active run's event log.
#' Before evaluating `expr`, records `"started"` intent fenced on the run's
#' monotonic `epoch`. After evaluating `expr`, commits the result (inline or in
#' CAS, supporting both `format = "rds"` and `format = "file"`). On replay,
#' returns the recorded value without re-executing `expr`, and signals
#' `tarshare_replay_mismatch` if the step name at that sequence position changed.
#'
#' When called outside an active [tarshare_run()] or [tarshare_worker()], simply
#' evaluates `expr` directly.
#'
#' @param name Step label (must match across replays at the same sequence index).
#' @param expr R expression to checkpoint (captured unevaluated).
#' @param format Step value format: `"rds"` (default) or `"file"`.
#' @param env Evaluation environment (default `parent.frame()`).
#' @return The step value (or mirror paths when `format = "file"`).
#' @export
tarshare_step <- function(name, expr, format = c("rds", "file"), env = parent.frame()) {
  tarshare_string(name, "name")
  format <- match.arg(format)
  expr_sub <- substitute(expr)
  ctx <- tarshare_active_run()
  if (is.null(ctx)) {
    return(eval(expr_sub, envir = env))
  }
  tarshare_step_eval(ctx, name = name, format = format, fn = function() eval(expr_sub, envir = env))
}

tarshare_step_eval <- function(ctx, name, format, fn) {
  if (isTRUE(ctx$in_step)) {
    tarshare_abort("tarshare_storage_error",
                   paste0("Nested tarshare_step() is not permitted inside an active step ('", name, "')."))
  }
  ctx$seq <- ctx$seq + 1L
  seq_i <- ctx$seq

  ev <- tarshare_store_call(ctx$store, "step_begin", list(
    key = ctx$key, seq = seq_i, name = name, epoch = ctx$epoch, format = format
  ))

  if (identical(ev$state, "completed")) {
    tarshare_event("step_replay", ctx$key, step = name, seq = seq_i)
    return(tarshare_store_fetch_result(
      ctx$store,
      format = ev$format %||% format,
      artifact_id = ev$artifact_id,
      result_inline = ev$value_inline
    ))
  }

  ctx$in_step <- TRUE
  on.exit({ ctx$in_step <- FALSE }, add = TRUE)
  val <- fn()
  packed <- if (identical(format, "file")) {
    tarshare_pack_files(val)
  } else {
    tarshare_pack_rds(val, inline_max_bytes = ctx$store$inline_max_bytes)
  }
  if (!is.null(packed$file_path)) {
    on.exit(unlink(packed$file_path), add = TRUE)
  }

  tarshare_store_upload_artifact(ctx$store, packed)
  inline_b64 <- if (!is.null(packed$inline)) tarshare_base64_encode(packed$inline) else NULL

  committed <- tarshare_store_call(ctx$store, "step_commit", list(
    key = ctx$key, seq = seq_i, name = name, epoch = ctx$epoch,
    format = format, artifact_id = packed$artifact_id, value_inline = inline_b64
  ))
  tarshare_event("step_commit", ctx$key, step = name, seq = seq_i)

  if (!identical(committed$artifact_id, packed$artifact_id) &&
      (!is.null(committed$value_inline) || !is.null(committed$artifact_id))) {
    return(tarshare_store_fetch_result(
      ctx$store, format = committed$format %||% format,
      artifact_id = committed$artifact_id,
      result_inline = committed$value_inline
    ))
  }
  if (identical(format, "file")) {
    paths <- tarshare_unpack_files(packed$file_path, packed$artifact_id, ctx$store$mirror)
    if (is.finite(ctx$store$mirror_max_bytes)) {
      try(tarshare_mirror_prune(ctx$store, max_bytes = ctx$store$mirror_max_bytes), silent = TRUE)
    }
    return(paths)
  }
  tarshare_restore_value(val)
}

#' Durable step with bounded exponential-backoff retries
#'
#' Wraps [tarshare_step()] with automatic retries on transient errors before
#' surfacing the final error. Control conditions (`tarshare_epoch_lost`,
#' `tarshare_cancelled`, `tarshare_replay_mismatch`, `tarshare_suspend`) are
#' never retried.
#'
#' @param name Step label.
#' @param expr R expression to evaluate.
#' @param max_attempts Maximum attempts (>= 1, default `3L`).
#' @param backoff Base backoff delay in seconds (doubled each retry, default `0.1`).
#' @param format Step format: `"rds"` (default) or `"file"`.
#' @param env Evaluation environment.
#' @return The step value.
#' @export
tarshare_step_retrying <- function(name, expr, max_attempts = 3L, backoff = 0.1,
                                   format = c("rds", "file"), env = parent.frame()) {
  tarshare_string(name, "name")
  max_attempts <- tarshare_count(max_attempts, "max_attempts", min = 1L)
  tarshare_seconds(backoff, "backoff")
  format <- match.arg(format)
  expr_sub <- substitute(expr)
  ctx <- tarshare_active_run()

  run_attempts <- function() {
    last_err <- NULL
    for (attempt in seq_len(max_attempts)) {
      ok <- FALSE
      val <- tryCatch({
        res <- eval(expr_sub, envir = env)
        ok <- TRUE
        res
      }, tarshare_control = function(cnd) {
        signalCondition(cnd)
      }, tarshare_epoch_lost = function(cnd) {
        stop(cnd)
      }, tarshare_cancelled = function(cnd) {
        stop(cnd)
      }, tarshare_replay_mismatch = function(cnd) {
        stop(cnd)
      }, error = function(e) {
        last_err <<- e
        NULL
      })
      if (ok) return(val)
      if (attempt < max_attempts && backoff > 0) {
        Sys.sleep(backoff * (2^(attempt - 1L)))
      }
    }
    stop(last_err)
  }

  if (is.null(ctx)) return(run_attempts())
  tarshare_step_eval(ctx, name = name, format = format, fn = run_attempts)
}

#' Durably suspend a run for a fixed duration without holding a worker lease
#'
#' Records an absolute wake timestamp in the run's ordered event log and
#' suspends the run (`state = "suspended"`), immediately releasing the worker
#' lease so worker pools never deadlock while waiting on timers. Once the wake
#' time passes, any worker re-claims the run, replays prior steps, and continues.
#'
#' @param seconds Nonnegative duration in seconds.
#' @param name Optional label for this timer checkpoint (default `"sleep"`).
#' @return `NULL`, invisibly.
#' @export
tarshare_sleep <- function(seconds, name = "sleep") {
  tarshare_seconds(seconds, "seconds")
  tarshare_string(name, "name")
  ctx <- tarshare_active_run()
  if (is.null(ctx)) {
    if (seconds > 0) Sys.sleep(seconds)
    return(invisible(NULL))
  }
  if (isTRUE(ctx$in_step)) {
    tarshare_abort("tarshare_storage_error", "tarshare_sleep() cannot be called inside tarshare_step().")
  }
  ctx$seq <- ctx$seq + 1L
  seq_i <- ctx$seq
  res <- tarshare_store_call(ctx$store, "step_sleep", list(
    key = ctx$key, seq = seq_i, name = paste0("__sleep:", name),
    epoch = ctx$epoch, sleep_ms = round(seconds * 1000)
  ))
  if (identical(res$status, "suspended")) {
    tarshare_signal_control("tarshare_suspend", wake_at_ms = as.numeric(res$wake_at_ms))
  }
  invisible(NULL)
}

#' Send or wait for a durable named signal on a run
#'
#' `tarshare_wait_signal()` consumes the next queued signal with `name` for the
#' active run and checkpoints its payload in the ordered event log. If no signal
#' has arrived yet, it suspends the run and releases its worker lease until
#' `tarshare_signal()` delivers one.
#'
#' @param name Signal name.
#' @param key Run key or `tarshare_handle` receiving the signal.
#' @param payload Optional R value attached to the signal.
#' @param store A `tarshare_store` handle (defaults to `key$store` or
#'   [tarshare_default_store()]).
#' @param step_name Optional explicit step name in the event log.
#' @return For `tarshare_wait_signal()`, the signal payload. For
#'   `tarshare_signal()`, `TRUE` invisibly.
#' @export
tarshare_wait_signal <- function(name, step_name = NULL) {
  tarshare_string(name, "name")
  ctx <- tarshare_active_run()
  if (is.null(ctx)) {
    tarshare_abort("tarshare_storage_error", "tarshare_wait_signal() must be called inside a tarshare run.")
  }
  if (isTRUE(ctx$in_step)) {
    tarshare_abort("tarshare_storage_error", "tarshare_wait_signal() cannot be called inside tarshare_step().")
  }
  sname <- paste0("__signal:", step_name %||% name)
  ctx$seq <- ctx$seq + 1L
  seq_i <- ctx$seq

  res <- tarshare_store_call(ctx$store, "step_wait_signal", list(
    key = ctx$key, seq = seq_i, step_name = sname, signal_name = name, epoch = ctx$epoch
  ))
  if (identical(res$status, "suspended")) {
    tarshare_signal_control("tarshare_suspend", wait_signal = name)
  }
  tarshare_store_fetch_result(
    ctx$store, format = "rds", artifact_id = res$artifact_id, result_inline = res$value_inline
  )
}

#' @rdname tarshare_wait_signal
#' @export
tarshare_signal <- function(key, name, payload = NULL, store = NULL) {
  tarshare_string(name, "name")
  if (inherits(key, "tarshare_handle")) {
    if (is.null(store)) store <- key$store
    key <- key$key
  }
  tarshare_string(key, "key")
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)

  packed <- tarshare_pack_rds(payload, inline_max_bytes = st$inline_max_bytes)
  if (!is.null(packed$file_path)) on.exit(unlink(packed$file_path), add = TRUE)
  tarshare_store_upload_artifact(st, packed)
  inline_b64 <- if (!is.null(packed$inline)) tarshare_base64_encode(packed$inline) else NULL

  tarshare_store_call(st, "signal", list(
    key = key, name = name, payload_inline = inline_b64, artifact_id = packed$artifact_id
  ))
  invisible(TRUE)
}

#' Start an asynchronous durable run or dispatch a worker job
#'
#' `tarshare_dispatch()` enqueues a named handler call in `store` for execution
#' by [tarshare_worker()] processes and returns a `tarshare_handle` immediately.
#'
#' `tarshare_start()` launches an arbitrary R expression asynchronously in a
#' background R process (via `callr`) against `store` and returns a
#' `tarshare_handle` immediately. Compose handles with [tarshare_await()],
#' [tarshare_all()], [tarshare_race()], [tarshare_status()], and
#' [tarshare_cancel()].
#'
#' @param handler Name of a handler registered in [tarshare_worker()].
#' @param args Named list of arguments passed to `handler`.
#' @param expr Unevaluated R expression for `tarshare_start()`.
#' @param store A `tarshare_store` handle (or `NULL` for default store).
#' @param inputs Optional named list of explicit inputs for `tarshare_start()`.
#' @param format Result format: `"rds"` (default) or `"file"`.
#' @param owner Optional retention owner string.
#' @param seed Optional integer RNG seed.
#' @param context Optional [tarshare_context()] object.
#' @param profile Key profile: `"portable"` (default) or `"strict"`.
#' @param key Optional explicit run key.
#' @param parent Optional parent run key or handle (defaults to active run when nested).
#' @param env Evaluation environment for `tarshare_start()`.
#' @return A `tarshare_handle` object.
#' @export
tarshare_dispatch <- function(handler,
                              args = list(),
                              store = NULL,
                              format = c("rds", "file"),
                              owner = NULL,
                              context = NULL,
                              key = NULL,
                              parent = NULL) {
  tarshare_string(handler, "handler")
  if (!is.list(args)) stop("args must be a list.", call. = FALSE)
  if (!is.null(context) && !inherits(context, "tarshare_context")) {
    stop("context must be NULL or a tarshare_context() object.", call. = FALSE)
  }
  format <- match.arg(format)
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  eff_owner <- owner %||% st$owner

  active <- tarshare_active_run()
  parent_key <- if (!is.null(parent)) {
    if (inherits(parent, "tarshare_handle")) parent$key else as.character(parent)
  } else if (!is.null(active)) {
    active$key
  } else {
    NULL
  }

  clean_args <- tarshare_sanitize_value(args, for_fingerprint = FALSE)
  payload_raw <- serialize(clean_args, NULL, version = 3L)
  payload_b64 <- tarshare_base64_encode(payload_raw)

  if (is.null(key)) {
    pkg_set <- new.env(parent = emptyenv())
    seen_fns <- new.env(parent = emptyenv())
    key <- digest::digest(list(
      schema = "tarshare.dispatch.v2",
      handler = handler,
      format = format,
      context = context,
      args = tarshare_fingerprint_value(args, pkg_set, seen_fns)
    ), algo = "sha256")
  } else {
    tarshare_string(key, "key")
  }

  tarshare_store_call(st, "submit", list(
    key = key, format = format, handler = handler,
    payload_inline = payload_b64, parent_key = parent_key
  ))

  if (own_store) {
    tarshare_disconnect(st)
    st <- NULL
  }

  structure(
    list(key = key, store = st, format = format, owner = eff_owner, process = NULL),
    class = "tarshare_handle"
  )
}

#' @rdname tarshare_dispatch
#' @export
tarshare_start <- function(expr,
                           store = NULL,
                           inputs = NULL,
                           format = c("rds", "file"),
                           owner = NULL,
                           seed = NULL,
                           context = NULL,
                           profile = c("portable", "strict"),
                           key = NULL,
                           parent = NULL,
                           env = parent.frame()) {
  if (!requireNamespace("callr", quietly = TRUE)) {
    stop("tarshare_start() requires the 'callr' package; use tarshare_dispatch() + tarshare_worker() otherwise.",
         call. = FALSE)
  }
  expr_sub <- substitute(expr)
  format <- match.arg(format)
  profile <- match.arg(profile)
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  eff_owner <- owner %||% st$owner

  active <- tarshare_active_run()
  parent_key <- if (!is.null(parent)) {
    if (inherits(parent, "tarshare_handle")) parent$key else as.character(parent)
  } else if (!is.null(active)) {
    active$key
  } else {
    NULL
  }

  if (is.null(key)) {
    key <- tarshare_key_expr(
      expr = expr_sub, env = env, inputs = inputs, format = format,
      seed = seed, context = context, profile = profile
    )
  } else {
    tarshare_string(key, "key")
  }

  # Register runnable row immediately so tarshare_status()/tarshare_cancel() see it before worker starts
  tarshare_store_call(st, "submit", list(
    key = key, format = format, handler = NULL,
    payload_inline = NULL, parent_key = parent_key
  ))

  # Capture referenced free variables from `env` so expressions referencing local vars work in callr child
  free_globals <- list()
  input_names <- if (!is.null(inputs)) names(inputs) else character()
  for (v in tarshare_find_free_globals(expr_sub, exclude = input_names)) {
    found <- tarshare_lookup_binding(v, env)
    if (!is.null(found) && is.null(found$namespace)) {
      free_globals[[v]] <- found$value
    }
  }

  # Capture full connection config (including tls, obj_options, insecure, timeout) for background process
  bg_args <- list(
    run_call = bquote(tarshare::tarshare_run(
      .(expr_sub),
      store = st_bg, inputs = a$inputs, format = a$format,
      owner = a$owner, seed = a$seed, context = a$context, profile = a$profile,
      key = a$key, parent = a$parent_key, env = eval_env_bg
    )),
    target = st$target,
    mirror = st$mirror,
    owner = eff_owner,
    tls = st$tls,
    obj_options = st$obj_options,
    insecure = isTRUE(st$insecure),
    timeout = st$timeout,
    inputs = inputs,
    free_globals = free_globals,
    format = format,
    seed = seed,
    context = context,
    profile = profile,
    key = key,
    parent_key = parent_key,
    lease_ttl = st$lease_ttl,
    inline_max_bytes = st$inline_max_bytes
  )

  proc <- callr::r_bg(
    func = function(a) {
      st_bg <- tarshare::tarshare_connect(
        target = a$target, mirror = a$mirror, owner = a$owner,
        tls = a$tls, obj_options = a$obj_options, insecure = a$insecure,
        timeout = a$timeout, lease_ttl = a$lease_ttl,
        inline_max_bytes = a$inline_max_bytes
      )
      on.exit(tarshare::tarshare_disconnect(st_bg), add = TRUE)
      eval_env_bg <- new.env(parent = globalenv())
      for (nm in names(a$free_globals)) {
        assign(nm, a$free_globals[[nm]], envir = eval_env_bg)
      }
      eval(a$run_call, envir = environment())
    },
    args = list(a = bg_args),
    supervise = TRUE
  )

  if (own_store) {
    tarshare_disconnect(st)
    st <- NULL
  }

  structure(
    list(key = key, store = st, format = format, owner = eff_owner, process = proc),
    class = "tarshare_handle"
  )
}

#' @export
print.tarshare_handle <- function(x, ...) {
  cat("<tarshare_handle> ", x$key, " (", x$format, ")\n", sep = "")
  invisible(x)
}

#' Await one or more durable run handles
#'
#' `tarshare_await()` waits until a run reaches a terminal state (`published`,
#' `cancelled`, or `failed`) and returns its value (or signals the matching
#' error). `tarshare_all()` awaits a list of handles and returns their results
#' in order. `tarshare_race()` returns the first handle to finish.
#'
#' @param handle A `tarshare_handle` or run key string.
#' @param handles A nonempty list of `tarshare_handle` objects.
#' @param store Store handle when `handle` is a key string.
#' @param owner Optional retention owner override.
#' @param timeout Maximum seconds to wait (default `Inf`).
#' @param poll Polling interval in seconds (default `0.05`).
#' @return The materialized result (`tarshare_await`), list of results
#'   (`tarshare_all`), or `list(index, key, value)` (`tarshare_race`).
#' @export
tarshare_await <- function(handle, store = NULL, owner = NULL,
                           timeout = Inf, poll = 0.05) {
  tarshare_seconds(timeout, "timeout", allow_inf = TRUE)
  tarshare_seconds(poll, "poll", positive = TRUE)
  own_store <- FALSE
  if (inherits(handle, "tarshare_handle")) {
    if (!is.null(store) && !inherits(store, "tarshare_store")) own_store <- TRUE
    st <- tarshare_resolve_store(store %||% handle$store)
    key <- handle$key
    eff_owner <- owner %||% handle$owner %||% st$owner
    fmt <- handle$format
    proc <- handle$process
  } else {
    tarshare_string(handle, "handle")
    own_store <- !inherits(store, "tarshare_store") && !is.null(store)
    st <- tarshare_resolve_store(store)
    key <- handle
    eff_owner <- owner %||% st$owner
    fmt <- "rds"
    proc <- NULL
  }
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)

  deadline <- if (is.finite(timeout)) Sys.time() + timeout else NULL
  repeat {
    res <- tarshare_store_call(st, "await", list(key = key, owner = eff_owner))
    if (identical(res$state, "published")) {
      return(tarshare_store_fetch_result(
        st, format = res$format %||% fmt,
        artifact_id = res$artifact_id,
        result_inline = res$result_inline,
        size_bytes = res$size_bytes
      ))
    }
    if (identical(res$state, "cancelled")) {
      tarshare_abort("tarshare_cancelled", paste("Run was cancelled:", key), key = key)
    }
    if (identical(res$state, "failed")) {
      tarshare_abort("tarshare_run_failed",
                     paste0("Run failed (", key, "): ", res$error_msg %||% "unknown error"),
                     key = key)
    }
    if (!is.null(proc) && !proc$is_alive()) {
      # Surface background error if process exited without publishing
      err <- tryCatch({ proc$get_result(); NULL }, error = function(e) e)
      if (!is.null(err)) {
        # Re-check store once in case it published right before exit
        res2 <- tarshare_store_call(st, "await", list(key = key, owner = eff_owner))
        if (identical(res2$state, "published")) {
          return(tarshare_store_fetch_result(
            st, format = res2$format %||% fmt,
            artifact_id = res2$artifact_id,
            result_inline = res2$result_inline,
            size_bytes = res2$size_bytes
          ))
        }
        stop(err)
      }
    }
    if (!is.null(deadline) && Sys.time() >= deadline) {
      tarshare_abort("tarshare_timeout", paste("Timed out awaiting run:", key), key = key)
    }
    Sys.sleep(poll)
  }
}

#' @rdname tarshare_await
#' @export
tarshare_all <- function(handles, timeout = Inf, poll = 0.05) {
  if (!is.list(handles)) stop("handles must be a list of tarshare_handle objects.", call. = FALSE)
  if (length(handles) == 0L) return(list())
  tarshare_seconds(timeout, "timeout", allow_inf = TRUE)
  deadline <- if (is.finite(timeout)) Sys.time() + timeout else NULL
  out <- vector("list", length(handles))
  names(out) <- names(handles)
  for (i in seq_along(handles)) {
    rem <- if (is.null(deadline)) Inf else max(0, as.numeric(difftime(deadline, Sys.time(), units = "secs")))
    out[[i]] <- tarshare_await(handles[[i]], timeout = rem, poll = poll)
  }
  out
}

#' @rdname tarshare_await
#' @export
tarshare_race <- function(handles, timeout = Inf, poll = 0.05) {
  if (!is.list(handles) || length(handles) == 0L) {
    stop("handles must be a nonempty list of tarshare_handle objects.", call. = FALSE)
  }
  tarshare_seconds(timeout, "timeout", allow_inf = TRUE)
  tarshare_seconds(poll, "poll", positive = TRUE)
  deadline <- if (is.finite(timeout)) Sys.time() + timeout else NULL
  repeat {
    for (i in seq_along(handles)) {
      h <- handles[[i]]
      res <- tarshare_store_call(h$store, "await", list(key = h$key, owner = h$owner %||% h$store$owner))
      if (identical(res$state, "published")) {
        val <- tarshare_store_fetch_result(
          h$store, format = res$format %||% h$format,
          artifact_id = res$artifact_id,
          result_inline = res$result_inline,
          size_bytes = res$size_bytes
        )
        return(list(index = i, key = h$key, value = val))
      }
      if (identical(res$state, "cancelled")) {
        tarshare_abort("tarshare_cancelled", paste("Raced run was cancelled:", h$key), key = h$key)
      }
      if (identical(res$state, "failed")) {
        tarshare_abort("tarshare_run_failed",
                       paste0("Raced run failed (", h$key, "): ", res$error_msg %||% "unknown error"),
                       key = h$key)
      }
      if (!is.null(h$process) && !h$process$is_alive()) {
        err <- tryCatch({ h$process$get_result(); NULL }, error = function(e) e)
        if (!is.null(err)) {
          res2 <- tarshare_store_call(h$store, "await", list(key = h$key, owner = h$owner %||% h$store$owner))
          if (identical(res2$state, "published")) {
            val <- tarshare_store_fetch_result(
              h$store, format = res2$format %||% h$format,
              artifact_id = res2$artifact_id,
              result_inline = res2$result_inline,
              size_bytes = res2$size_bytes
            )
            return(list(index = i, key = h$key, value = val))
          }
          stop(err)
        }
      }
    }
    if (!is.null(deadline) && Sys.time() >= deadline) {
      tarshare_abort("tarshare_timeout", "Timed out in tarshare_race().")
    }
    Sys.sleep(poll)
  }
}

#' Inspect status, events, or cancel runs in a store
#'
#' @param target A `tarshare_handle` or run key string.
#' @param store A `tarshare_store` handle (defaults to `target$store` or
#'   [tarshare_default_store()]).
#' @param cascade If `TRUE` (default), cancelling a parent run cascades to all
#'   open child runs.
#' @param state Optional state filter for `tarshare_runs()`.
#' @return Status list (`tarshare_status`, `tarshare_cancel`) or `data.frame`
#'   (`tarshare_runs`, `tarshare_events`).
#' @export
tarshare_status <- function(target, store = NULL) {
  if (inherits(target, "tarshare_handle")) {
    store <- store %||% target$store
    target <- target$key
  }
  tarshare_string(target, "target")
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  res <- tarshare_store_call(st, "await", list(key = target, owner = NULL, hold = FALSE))
  res$result_inline <- NULL
  res
}

#' @rdname tarshare_status
#' @export
tarshare_cancel <- function(target, store = NULL, cascade = TRUE) {
  tarshare_flag(cascade, "cascade")
  proc <- NULL
  if (inherits(target, "tarshare_handle")) {
    store <- store %||% target$store
    proc <- target$process
    target <- target$key
  }
  tarshare_string(target, "target")
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  res <- tarshare_store_call(st, "cancel", list(key = target, cascade = cascade))
  if (!is.null(proc) && proc$is_alive()) {
    try(proc$kill(), silent = TRUE)
  }
  res
}

#' @rdname tarshare_status
#' @export
tarshare_runs <- function(store = NULL, state = NULL) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  if (!is.null(state)) tarshare_string(state, "state")
  rows <- tarshare_store_call(st, "list_runs", list(state = state))
  cols <- c("key", "state", "epoch", "format", "artifact_id", "parent_key",
            "handler", "size_bytes", "wake_at_ms", "wait_signal", "error_msg",
            "created_ms", "updated_ms", "last_access_ms")
  if (length(rows) == 0L) {
    return(data.frame(
      key = character(), state = character(), epoch = numeric(), format = character(),
      artifact_id = character(), parent_key = character(), handler = character(),
      size_bytes = numeric(), wake_at_ms = numeric(), wait_signal = character(),
      error_msg = character(), created_ms = numeric(), updated_ms = numeric(),
      last_access_ms = numeric(), stringsAsFactors = FALSE
    ))
  }
  tarshare_rows_to_df(rows, cols)
}

#' @rdname tarshare_status
#' @export
tarshare_events <- function(target, store = NULL) {
  if (inherits(target, "tarshare_handle")) {
    store <- store %||% target$store
    target <- target$key
  }
  tarshare_string(target, "target")
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  rows <- tarshare_store_call(st, "list_events", list(key = target))
  cols <- c("key", "seq", "name", "state", "format", "artifact_id",
            "attempts", "error_msg", "updated_ms")
  if (length(rows) == 0L) {
    return(data.frame(
      key = character(), seq = integer(), name = character(), state = character(),
      format = character(), artifact_id = character(), attempts = integer(),
      error_msg = character(), updated_ms = numeric(), stringsAsFactors = FALSE
    ))
  }
  tarshare_rows_to_df(rows, cols)
}

tarshare_rows_to_df <- function(rows, cols) {
  num_cols <- c("epoch", "size_bytes", "wake_at_ms", "created_ms", "updated_ms", "last_access_ms")
  int_cols <- c("seq", "attempts")
  out <- list()
  for (col in cols) {
    if (col %in% num_cols) {
      out[[col]] <- vapply(rows, function(r) {
        v <- r[[col]]
        if (is.null(v)) NA_real_ else as.numeric(v)
      }, numeric(1L))
    } else if (col %in% int_cols) {
      out[[col]] <- vapply(rows, function(r) {
        v <- r[[col]]
        if (is.null(v)) NA_integer_ else as.integer(v)
      }, integer(1L))
    } else {
      out[[col]] <- vapply(rows, function(r) {
        v <- r[[col]]
        if (is.null(v)) NA_character_ else as.character(v)
      }, character(1L))
    }
  }
  as.data.frame(out, stringsAsFactors = FALSE)
}

#' Run a durable worker loop executing dispatched handlers
#'
#' Claims `'runnable'` jobs matching `names(handlers)` and runs them with full
#' step durability. When a handler calls [tarshare_sleep()] or
#' [tarshare_wait_signal()], the worker cleanly releases the run's lease and
#' immediately picks up the next runnable job without blocking.
#'
#' @param store A `tarshare_store` handle (or `NULL` for default store).
#' @param handlers Named list of R functions accepting the dispatched arguments.
#' @param max_runs Maximum handler executions (publish/fail/suspend) before
#'   returning (default `Inf`).
#' @param poll Seconds to sleep when no runnable job is available (default `0.05`).
#' @param idle_timeout Seconds of consecutive idleness before returning
#'   (default `Inf`).
#' @param owner Optional retention owner for published results.
#' @return Integer count of completed handler turns, invisibly.
#' @export
tarshare_worker <- function(store, handlers, max_runs = Inf, poll = 0.05,
                            idle_timeout = Inf, owner = NULL) {
  if (!is.list(handlers) || length(handlers) == 0L || is.null(names(handlers)) ||
      any(!nzchar(names(handlers))) || !all(vapply(handlers, is.function, logical(1L)))) {
    stop("handlers must be a nonempty named list of functions.", call. = FALSE)
  }
  max_runs <- tarshare_count(max_runs, "max_runs", min = 1L, allow_inf = TRUE)
  tarshare_seconds(poll, "poll", positive = TRUE)
  tarshare_seconds(idle_timeout, "idle_timeout", allow_inf = TRUE)

  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  eff_owner <- owner %||% st$owner
  hnames <- as.list(names(handlers))
  done <- 0L
  idle_since <- NULL

  repeat {
    if (done >= max_runs) break
    job <- tarshare_store_call(st, "worker_next", list(handlers = hnames))
    if (!isTRUE(job$found)) {
      if (is.null(idle_since)) idle_since <- Sys.time()
      if (is.finite(idle_timeout) &&
          as.numeric(difftime(Sys.time(), idle_since, units = "secs")) >= idle_timeout) {
        break
      }
      Sys.sleep(poll)
      next
    }
    idle_since <- NULL
    handler_fn <- handlers[[job$handler]]
    run_seed <- tarshare_seed_from_key(job$key)
    err_seen <- NULL
    transient_err <- FALSE
    exec <- tryCatch({
      call_args <- if (!is.null(job$payload_inline) && nzchar(job$payload_inline)) {
        tarshare_unpack_rds_raw(tarshare_base64_decode(job$payload_inline))
      } else {
        list()
      }
      tarshare_execute_leased(
        store = st, key = job$key, epoch = as.numeric(job$epoch),
        format = job$format %||% "rds", owner = eff_owner, run_seed = run_seed,
        fn = function() do.call(handler_fn, call_args),
        abandon_on_error = FALSE
      )
    }, tarshare_storage_error = function(e) {
      transient_err <<- TRUE
      list(status = "retry")
    }, error = function(e) {
      err_seen <<- e
      list(status = "failed")
    })
    if (transient_err) {
      try(tarshare_store_call(st, "abandon", list(
        key = job$key, epoch = as.numeric(job$epoch)
      )), silent = TRUE)
      Sys.sleep(min(poll, 0.05))
      next
    }
    if (identical(exec$status, "retry")) {
      Sys.sleep(min(poll, 0.02))
      next
    }
    if (identical(exec$status, "failed") && !is.null(err_seen)) {
      try(tarshare_store_call(st, "fail", list(
        key = job$key, epoch = as.numeric(job$epoch),
        error_msg = conditionMessage(err_seen)
      )), silent = TRUE)
    }
    done <- done + 1L
  }
  invisible(done)
}
