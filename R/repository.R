#' Create a targets content-addressable repository backed by tarshare
#'
#' Returns a [targets::tar_repository_cas()] format string that stores and
#' retrieves target payloads directly in a tarshare store's CAS layer
#' (`ducknng_obj_*` or streaming NNG RPC relay) without embedding store
#' credentials in `_targets/meta/meta`.
#'
#' @param store Optional `tarshare_store` handle (registered via
#'   [tarshare_use_store()] if supplied); defaults to `NULL`, resolving
#'   [tarshare_default_store()] at runtime.
#' @return A `targets` repository format string.
#' @export
tarshare_repository <- function(store = NULL) {
  if (!is.null(store)) {
    if (!inherits(store, "tarshare_store")) {
      stop("store must be NULL or a tarshare_store object.", call. = FALSE)
    }
    tarshare_use_store(store)
  }
  targets::tar_repository_cas(
    upload = function(key, path) {
      tarshare::tarshare_cas_upload(key, path, store = tarshare::tarshare_default_store())
    },
    download = function(key, path) {
      tarshare::tarshare_cas_download(key, path, store = tarshare::tarshare_default_store())
    },
    exists = function(key) {
      tarshare::tarshare_cas_exists(key, store = tarshare::tarshare_default_store())
    },
    list = function(keys) {
      tarshare::tarshare_cas_list(keys, store = tarshare::tarshare_default_store())
    },
    consistent = TRUE
  )
}

#' Low-level CAS transfer helpers for [tarshare_repository()]
#'
#' @param key,keys Character CAS key(s).
#' @param path Local file path to upload from or download to.
#' @param store A `tarshare_store` handle (defaults to [tarshare_default_store()]).
#' @return Transfer result (`NULL`, destination `path`, logical, or matching keys).
#' @keywords internal
#' @name tarshare_cas
#' @export
tarshare_cas_upload <- function(key, path, store = tarshare_default_store()) {
  tarshare_cas_put_file(store, key, path)
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_download <- function(key, path, store = tarshare_default_store()) {
  tarshare_cas_get_file(store, key, path)
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_exists <- function(key, store = tarshare_default_store()) {
  tarshare_cas_has_key(store, key)
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_list <- function(keys, store = tarshare_default_store()) {
  tarshare_cas_list_keys(store, keys)
}

tarshare_cas_obj_key <- function(key) {
  if (!tarshare_is_safe_key(key) || nchar(key) < 2L) {
    tarshare_storage_error(paste("Invalid CAS key:", key))
  }
  paste0("cas/", substr(key, 1L, 2L), "/", key)
}

tarshare_cas_put_file <- function(store, key, path) {
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    res <- DBI::dbGetQuery(
      store$con,
      "SELECT ducknng_obj_put_file(?, ?, ?, '*', NULL) AS r",
      params = list(store$direct_obj_name, obj_key, normalizePath(path, winslash = "/", mustWork = TRUE))
    )$r
    if (!isTRUE(res$ok) && !isTRUE(res$conflict)) {
      tarshare_storage_error(paste("CAS upload failed for key:", key))
    }
    if (identical(store$backend, "rpc")) {
      tarshare_store_call(store, "cas_commit", list(key = key))
    }
    return(invisible(NULL))
  }
  # RPC chunk relay fallback using dedicated cas_* verbs (isolated from run-GC, handles 0-byte files)
  in_con <- file(path, "rb")
  on.exit(close(in_con), add = TRUE)
  seq_i <- 0L
  repeat {
    buf <- readBin(in_con, what = "raw", n = TARSHARE_CHUNK_BYTES)
    if (length(buf) == 0L) {
      if (seq_i == 0L) {
        tarshare_store_call(store, "cas_put_chunk", list(key = key, seq = 0L), body = raw(0L))
      }
      break
    }
    tarshare_store_call(store, "cas_put_chunk", list(key = key, seq = seq_i), body = buf)
    seq_i <- seq_i + 1L
  }
  tarshare_store_call(store, "cas_put_commit", list(key = key))
  invisible(NULL)
}

tarshare_cas_get_file <- function(store, key, path) {
  tarshare_mkdir(dirname(path))
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    res <- DBI::dbGetQuery(
      store$con,
      "SELECT ducknng_obj_get_file(?, ?, ?) AS r",
      params = list(store$direct_obj_name, obj_key, path)
    )$r
    if (!isTRUE(res$found)) tarshare_storage_error(paste("CAS object not found:", key))
    return(invisible(path))
  }
  # RPC chunk relay fallback
  st <- tarshare_store_call(store, "cas_stat", list(key = key))
  if (!isTRUE(st$exists)) tarshare_storage_error(paste("CAS object not found:", key))
  out_con <- file(path, "wb")
  on.exit(close(out_con), add = TRUE)
  offset <- 0
  total <- as.numeric(st$size_bytes %||% 0)
  if (total > 0) {
    repeat {
      take <- min(TARSHARE_CHUNK_BYTES, total - offset)
      if (take <= 0) break
      chunk <- tarshare_store_call(
        store, "cas_get_chunk",
        list(key = key, offset = offset, length = as.integer(take)),
        raw_reply = TRUE
      )
      if (length(chunk) == 0L) break
      writeBin(chunk, out_con)
      offset <- offset + length(chunk)
      if (offset >= total || length(chunk) < take) break
    }
  }
  invisible(path)
}

tarshare_cas_has_key <- function(store, key) {
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    return(isTRUE(DBI::dbGetQuery(
      store$con, "SELECT ducknng_obj_stat(?, ?) AS r",
      params = list(store$direct_obj_name, obj_key)
    )$r$exists))
  }
  isTRUE(tarshare_store_call(store, "cas_stat", list(key = key))$exists)
}

tarshare_cas_list_keys <- function(store, keys) {
  if (length(keys) == 0L) return(character())
  if (!is.null(store$direct_obj_name)) {
    df <- tarshare_obj_ls_all(store$con, store$direct_obj_name, "cas/")
    present <- basename(df$key)
    return(intersect(keys, present))
  }
  res <- tarshare_store_call(store, "cas_list", list(keys = as.list(as.character(keys))))
  if (is.null(res) || length(res) == 0L) return(character())
  intersect(keys, unlist(res, use.names = FALSE))
}
