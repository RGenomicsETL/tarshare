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

tarshare_is_sha256 <- function(value) {
  is.character(value) && length(value) == 1L && !is.na(value) && grepl("^[0-9a-f]{64}$", value)
}

tarshare_valid_sha256 <- function(value, name = "artifact_id") {
  if (!tarshare_is_sha256(value)) {
    tarshare_storage_error(paste0(name, " must be a 64-character lowercase SHA-256 hex digest: ", value))
  }
  invisible(value)
}

tarshare_is_safe_key <- function(value) {
  is.character(value) && length(value) == 1L && !is.na(value) && nzchar(value) &&
    grepl("^[A-Za-z0-9._-]+$", value) && !grepl("..", value, fixed = TRUE)
}

tarshare_valid_key <- function(value, name = "key") {
  tarshare_string(value, name)
  if (grepl("[\x01-\x1f\x7f]", value) || grepl("/", value, fixed = TRUE) ||
      grepl("\\", value, fixed = TRUE) || grepl("..", value, fixed = TRUE)) {
    stop(name, " must not contain '/', '\\', '..', or control characters.", call. = FALSE)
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

# Cryptographically strong hex token from OS CSPRNG — never touches R's .Random.seed.
tarshare_rand_hex <- function(nbytes = 16L) {
  if (file.exists("/dev/urandom")) {
    con <- file("/dev/urandom", "rb", raw = TRUE)
    on.exit(close(con), add = TRUE)
    bytes <- readBin(con, what = "raw", n = nbytes)
    if (length(bytes) == nbytes) {
      return(paste(format(bytes), collapse = ""))
    }
  }
  # Portable fallback via DuckDB UUID (uses OS entropy, never R's PRNG)
  con <- tarshare_local_con()
  u <- gsub("-", "", DBI::dbGetQuery(con, "SELECT uuid()::VARCHAR AS u")$u[[1L]], fixed = TRUE)
  while (nchar(u) < nbytes * 2L) {
    u <- paste0(u, gsub("-", "", DBI::dbGetQuery(con, "SELECT uuid()::VARCHAR AS u")$u[[1L]], fixed = TRUE))
  }
  substr(u, 1L, nbytes * 2L)
}

tarshare_timeout_ms <- function(timeout_sec) {
  ms <- floor(as.numeric(timeout_sec) * 1000)
  as.integer(min(ms, 2147483000))
}

tarshare_sql_quote <- function(x) {
  if (!is.character(x) || length(x) != 1L || is.na(x)) {
    tarshare_storage_error("SQL string argument must be a single non-NA string.")
  }
  paste0("'", gsub("'", "''", x, fixed = TRUE), "'")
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
