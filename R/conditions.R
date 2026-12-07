tarshare_abort <- function(class, message, ..., parent = NULL) {
  stop(structure(
    class = c(class, "tarshare_error", "error", "condition"),
    list(message = message, call = NULL, parent = parent, ...)
  ))
}

tarshare_storage_error <- function(message, parent = NULL) {
  tarshare_abort("tarshare_storage_error", message, parent = parent)
}

tarshare_identity_error <- function(message, parent = NULL) {
  tarshare_abort("tarshare_identity_error", message, parent = parent)
}

tarshare_signal_control <- function(class, ...) {
  signalCondition(structure(
    class = c(class, "tarshare_control", "condition"),
    list(message = class, call = NULL, ...)
  ))
}

# Server SQL methods raise `error('<class>: <message>')`; ducknng wraps the text.
tarshare_server_error <- function(text, method) {
  found <- regmatches(text, regexec("(tarshare_[a-z_]+): (.*)$", text))[[1L]]
  if (length(found) > 0L) {
    tarshare_abort(found[[2L]], found[[3L]], method = method)
  }
  tarshare_abort(
    "tarshare_storage_error",
    paste0("Store request '", method, "' failed: ", text),
    method = method
  )
}

tarshare_string <- function(value, name) {
  if (!isTRUE(is.character(value) && length(value) == 1L && nzchar(value, keepNA = TRUE))) {
    stop(name, " must be one nonempty string.", call. = FALSE)
  }
  invisible(value)
}

tarshare_flag <- function(value, name) {
  if (!is.logical(value) || length(value) != 1L || is.na(value)) {
    stop(name, " must be TRUE or FALSE.", call. = FALSE)
  }
  invisible(value)
}

tarshare_seconds <- function(value, name, positive = FALSE, allow_inf = FALSE) {
  msg <- paste0(
    name, " must be a ",
    if (positive) "positive" else "nonnegative",
    if (!allow_inf) " finite",
    " number of seconds."
  )
  if (!is.numeric(value) || length(value) != 1L || is.na(value)) stop(msg, call. = FALSE)
  if (!allow_inf && !is.finite(value)) stop(msg, call. = FALSE)
  if (value < 0 || (positive && value == 0)) stop(msg, call. = FALSE)
  invisible(as.numeric(value))
}

tarshare_bytes_limit <- function(value, name, allow_inf = TRUE) {
  msg <- paste0(
    name, " must be a nonnegative number of bytes",
    if (allow_inf) " or Inf." else "."
  )
  if (!is.numeric(value) || length(value) != 1L || is.na(value)) stop(msg, call. = FALSE)
  if (allow_inf && is.infinite(value) && value > 0) return(invisible(Inf))
  if (!is.finite(value) || value < 0) stop(msg, call. = FALSE)
  invisible(as.numeric(value))
}

tarshare_count <- function(value, name, min = 1L, allow_inf = FALSE) {
  msg <- paste0(
    name, " must be a single ",
    if (min == 0L) "nonnegative" else paste0("integer >= ", min),
    if (allow_inf) " number or Inf." else " integer."
  )
  if (!is.numeric(value) || length(value) != 1L || is.na(value)) stop(msg, call. = FALSE)
  if (allow_inf && is.infinite(value) && value > 0) return(invisible(Inf))
  if (!is.finite(value) || value < min || value > .Machine$integer.max ||
      value != trunc(value)) {
    stop(msg, call. = FALSE)
  }
  invisible(as.integer(value))
}

tarshare_mkdir <- function(path) {
  if (!dir.exists(path) && !dir.create(path, recursive = TRUE, showWarnings = FALSE) &&
      !dir.exists(path)) {
    tarshare_storage_error(paste("Could not create directory:", path))
  }
  invisible(path)
}

tarshare_now_ms <- function() {
  floor(as.numeric(Sys.time()) * 1000)
}

tarshare_rand_hex <- function(nbytes = 16L) {
  bytes <- as.raw(sample.int(256L, nbytes, replace = TRUE) - 1L)
  paste(format(bytes), collapse = "")
}

tarshare_sql_quote <- function(x) {
  paste0("'", gsub("'", "''", as.character(x), fixed = TRUE), "'")
}

tarshare_sql_blob <- function(raw_vec) {
  if (is.null(raw_vec)) return("NULL")
  if (length(raw_vec) == 0L) return("''::BLOB")
  hex <- paste0("\\x", format(raw_vec), collapse = "")
  paste0("'", hex, "'::BLOB")
}

tarshare_base64_encode <- function(raw_vec) {
  jsonlite::base64_enc(raw_vec)
}

tarshare_base64_decode <- function(str) {
  if (is.null(str) || !nzchar(str)) return(raw())
  jsonlite::base64_dec(str)
}

tarshare_event <- function(event, key, ...) {
  message(structure(
    list(
      message = paste0("tarshare ", event, "\n"),
      call = NULL,
      event = event,
      key = key,
      ...
    ),
    class = c("tarshare_event", "message", "condition")
  ))
}
