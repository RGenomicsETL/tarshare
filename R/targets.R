#' Define a targets target backed by a shared tarshare store
#'
#' Creates a `targets` target whose computation runs through [tarshare_run()].
#' Transport parameters (URLs, mirror directories, TLS passwords, S3 secrets)
#' are resolved at runtime via [tarshare_default_store()] or `store`, never
#' embedded literally in `_targets/meta/meta`. Switching between a local
#' directory store, a served NNG store, and an S3 bucket does not invalidate
#' existing targets.
#'
#' @param name Target symbol (`tar_shared()`) or character string
#'   (`tar_shared_raw()`).
#' @param command Target R expression (unevaluated for `tar_shared()`, language
#'   object for `tar_shared_raw()`).
#' @param store Optional expression or symbol evaluating to a `tarshare_store`
#'   at pipeline runtime; defaults to `NULL`, which resolves
#'   [tarshare_default_store()].
#' @param format Result format: `"rds"` (default) or `"file"`.
#' @param profile Key profile: `"portable"` (default) or `"strict"`.
#' @param owner Optional retention owner override.
#' @param context Optional [tarshare_context()] object.
#' @param seed Optional integer RNG seed.
#' @param ... Further arguments passed to [targets::tar_target_raw()].
#' @return A `targets` target object.
#' @export
tar_shared <- function(name,
                       command,
                       store = NULL,
                       format = c("rds", "file"),
                       profile = c("portable", "strict"),
                       owner = NULL,
                       context = NULL,
                       seed = NULL,
                       ...) {
  name_str <- deparse(substitute(name))
  cmd_expr <- substitute(command)
  store_expr <- substitute(store)
  tar_shared_raw(
    name = name_str,
    command = cmd_expr,
    store = store_expr,
    format = format,
    profile = profile,
    owner = owner,
    context = context,
    seed = seed,
    ...
  )
}

#' @rdname tar_shared
#' @export
tar_shared_raw <- function(name,
                           command,
                           store = NULL,
                           format = c("rds", "file"),
                           profile = c("portable", "strict"),
                           owner = NULL,
                           context = NULL,
                           seed = NULL,
                           ...) {
  tarshare_string(name, "name")
  format <- match.arg(format)
  profile <- match.arg(profile)
  if (!is.null(owner)) tarshare_string(owner, "owner")
  if (!is.null(context) && !inherits(context, "tarshare_context")) {
    stop("context must be NULL or a tarshare_context() object.", call. = FALSE)
  }
  if (!is.null(seed)) seed <- tarshare_count(seed, "seed", min = 0L)

  # Keep the wrapped command free of credentials/URLs/mirrors: store resolves at runtime!
  if (is.call(store)) {
    head_txt <- paste(deparse(store[[1L]]), collapse = "")
    if (head_txt %in% c("tarshare_connect", "tarshare::tarshare_connect", "tarshare:::tarshare_connect")) {
      stop(
        "Do not pass a literal tarshare_connect(...) call to tar_shared(store = ...); ",
        "call tarshare_use_store(tarshare_connect(...)) in _targets.R or pass a symbol so ",
        "URLs and credentials are never recorded in _targets/meta/meta.",
        call. = FALSE
      )
    }
  }
  store_arg <- if (is.null(store)) {
    quote(tarshare::tarshare_default_store())
  } else if (inherits(store, "tarshare_store")) {
    # Never serialize a live connection or secrets into target AST; resolve via session store
    tarshare_use_store(store)
    quote(tarshare::tarshare_default_store())
  } else {
    store
  }

  wrapped <- bquote(
    tarshare::tarshare_run(
      .(command),
      store = .(store_arg),
      format = .(format),
      profile = .(profile),
      owner = .(owner),
      context = .(context),
      seed = .(seed)
    )
  )

  targets::tar_target_raw(
    name = name,
    command = wrapped,
    format = format,
    ...
  )
}

# Atomically record target_name -> key in `_targets/tarshare_pins/<target>.key` (parallel-safe).
tarshare_record_target_pin <- function(key) {
  if (!isTRUE(tryCatch(targets::tar_active(), error = function(e) FALSE))) return(invisible(NULL))
  tname <- tryCatch(targets::tar_name(), error = function(e) NULL)
  tstore <- tryCatch(targets::tar_path_store(), error = function(e) NULL)
  if (is.null(tname) || !nzchar(tname) || is.null(tstore) || !dir.exists(tstore)) {
    return(invisible(NULL))
  }
  pin_dir <- file.path(tstore, "tarshare_pins")
  try({
    tarshare_mkdir(pin_dir)
    dest <- file.path(pin_dir, paste0(digest::digest(tname, algo = "sha256"), ".pin"))
    tmp <- paste0(dest, ".tmp.", Sys.getpid(), ".", tarshare_rand_hex(4L))
    writeLines(c(tname, key), tmp)
    if (!file.rename(tmp, dest)) unlink(tmp)
  }, silent = TRUE)
  invisible(NULL)
}
