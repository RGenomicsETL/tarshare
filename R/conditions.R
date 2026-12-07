tarshare_abort <- function(class, message, ..., parent = NULL) {
  stop(structure(
    class = c(class, "tarshare_error", "error", "condition"),
    list(message = message, call = NULL, parent = parent, ...)
  ))
}

tarshare_storage_error <- function(message, parent = NULL) {
  tarshare_abort("tarshare_storage_error", message, parent = parent)
}

# Server verbs raise `error('<class>: <message>')`; ducknng wraps the text.
tarshare_server_error <- function(text, method) {
  found <- regmatches(text, regexec("(tarshare_[a-z_]+): (.*)$", text))[[1L]]
  if (length(found) > 0L) {
    tarshare_abort(found[[2L]], found[[3L]], method = method)
  }
  tarshare_abort("tarshare_storage_error",
                 paste0("Store request '", method, "' failed: ", text), method = method)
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
  msg <- paste0(name, " must be a ", if (positive) "positive" else "nonnegative",
                if (!allow_inf) " finite", " number of seconds.")
  if (!is.numeric(value) || length(value) != 1L || is.na(value)) stop(msg, call. = FALSE)
  if (!allow_inf && !is.finite(value)) stop(msg, call. = FALSE)
  if (value < 0 || (positive && value == 0)) stop(msg, call. = FALSE)
  invisible(value)
}

tarshare_count <- function(value, name, min = 1L, allow_inf = FALSE) {
  msg <- paste0(name, " must be a single ",
                if (min == 0L) "nonnegative" else paste0("integer >= ", min),
                if (allow_inf) " number or Inf." else " integer.")
  if (!is.numeric(value) || length(value) != 1L || is.na(value)) stop(msg, call. = FALSE)
  if (allow_inf && is.infinite(value) && value > 0) return(invisible(Inf))
  if (!is.finite(value) || value < min || value > .Machine$integer.max ||
      value != trunc(value)) {
    stop(msg, call. = FALSE)
  }
  invisible(as.integer(value))
}

tarshare_is_live <- function(x) {
  typeof(x) %in% c("environment", "externalptr", "weakref") || inherits(x, "connection")
}

tarshare_is_container <- function(x) {
  typeof(x) %in% c("language", "pairlist", "expression", "list")
}

tarshare_mkdir <- function(path) {
  if (!dir.exists(path) && !dir.create(path, recursive = TRUE, showWarnings = FALSE) &&
      !dir.exists(path)) {
    tarshare_storage_error(paste("Could not create directory:", path))
  }
  invisible(path)
}

tarshare_file_hash <- function(path) {
  digest::digest(file = path, algo = "sha256", serialize = FALSE)
}

tarshare_event <- function(event, key) {
  message(structure(
    list(message = paste0("tarshare ", event, "\n"),
         call = NULL, event = event, key = key),
    class = c("tarshare_event", "message", "condition")
  ))
}
