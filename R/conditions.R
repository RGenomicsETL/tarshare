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
  if (length(found)) {
    tarshare_abort(found[[2L]], found[[3L]], method = method)
  }
  tarshare_abort("tarshare_storage_error",
                 paste0("Store request '", method, "' failed: ", text), method = method)
}

tarshare_string <- function(value, name) {
  if (!is.character(value) || length(value) != 1L || is.na(value) || !nzchar(value)) {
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

tarshare_seconds <- function(value, name, positive = FALSE) {
  if (!is.numeric(value) || length(value) != 1L || is.na(value) || value < 0 ||
      (positive && value == 0)) {
    stop(name, " must be a ", if (positive) "positive" else "nonnegative",
         " number of seconds.", call. = FALSE)
  }
  invisible(value)
}

tarshare_is_key <- function(key) {
  is.character(key) && length(key) == 1L && !is.na(key) &&
    grepl("^[0-9a-f]{64}$", key)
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
    list(message = paste0("tarshare ", event, " ", substr(key, 1L, 12L), "\n"),
         call = NULL, event = event, key = key),
    class = c("tarshare_event", "message", "condition")
  ))
}
