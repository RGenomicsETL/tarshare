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

tarshare_cas_obj_key <- function(key) paste0("cas/", substr(key, 1L, 2L), "/", key)

tarshare_cas_put_file <- function(store, key, path) {
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    q <- sprintf(
      "SELECT ducknng_obj_put_file(%s, %s, %s, '*', NULL) AS r",
      tarshare_sql_quote(store$direct_obj_name), tarshare_sql_quote(obj_key),
      tarshare_sql_quote(normalizePath(path, winslash = "/", mustWork = TRUE))
    )
    res <- DBI::dbGetQuery(store$con, q)$r
    if (!isTRUE(res$ok) && !isTRUE(res$conflict)) {
      tarshare_storage_error(paste("CAS upload failed for key:", key))
    }
    if (identical(store$backend, "rpc")) {
      tarshare_store_call(store, "commit_artifact", list(
        artifact_id = key, obj_key = obj_key, format = "cas"
      ))
    }
    return(invisible(NULL))
  }
  # RPC chunk relay fallback
  sha <- tarshare_vfs_sha256_file(path)
  in_con <- file(path, "rb")
  on.exit(close(in_con), add = TRUE)
  seq_i <- 0L
  repeat {
    buf <- readBin(in_con, what = "raw", n = TARSHARE_CHUNK_BYTES)
    if (length(buf) == 0L) break
    tarshare_store_call(store, "put_chunk", list(artifact_id = sha, seq = seq_i), body = buf)
    seq_i <- seq_i + 1L
  }
  tarshare_store_call(store, "put_commit", list(
    artifact_id = sha, obj_key = obj_key, format = "cas"
  ))
  invisible(NULL)
}

tarshare_cas_get_file <- function(store, key, path) {
  tarshare_mkdir(dirname(path))
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    q <- sprintf(
      "SELECT ducknng_obj_get_file(%s, %s, %s) AS r",
      tarshare_sql_quote(store$direct_obj_name), tarshare_sql_quote(obj_key),
      tarshare_sql_quote(path)
    )
    res <- DBI::dbGetQuery(store$con, q)$r
    if (!isTRUE(res$found)) tarshare_storage_error(paste("CAS object not found:", key))
    return(invisible(path))
  }
  # RPC chunk relay fallback
  have <- tarshare_store_call(store, "have_artifact", list(artifact_id = key))
  if (!isTRUE(have$exists)) tarshare_storage_error(paste("CAS object not found:", key))
  out_con <- file(path, "wb")
  on.exit(close(out_con), add = TRUE)
  offset <- 0
  total <- as.numeric(have$size_bytes %||% 0)
  repeat {
    take <- if (total > 0) min(TARSHARE_CHUNK_BYTES, total - offset) else TARSHARE_CHUNK_BYTES
    if (take <= 0) break
    chunk <- tarshare_store_call(
      store, "get_chunk",
      list(artifact_id = key, offset = offset, length = as.integer(take)),
      raw_reply = TRUE
    )
    if (length(chunk) == 0L) break
    writeBin(chunk, out_con)
    offset <- offset + length(chunk)
    if (total > 0 && offset >= total) break
    if (length(chunk) < take) break
  }
  invisible(path)
}

tarshare_cas_has_key <- function(store, key) {
  obj_key <- tarshare_cas_obj_key(key)
  if (!is.null(store$direct_obj_name)) {
    q <- sprintf(
      "SELECT ducknng_obj_stat(%s, %s) AS r",
      tarshare_sql_quote(store$direct_obj_name), tarshare_sql_quote(obj_key)
    )
    return(isTRUE(DBI::dbGetQuery(store$con, q)$r$exists))
  }
  isTRUE(tarshare_store_call(store, "have_artifact", list(artifact_id = key))$exists)
}

tarshare_cas_list_keys <- function(store, keys) {
  if (length(keys) == 0L) return(character())
  if (!is.null(store$direct_obj_name)) {
    df <- tarshare_obj_ls_all(store$con, store$direct_obj_name, "cas/")
    present <- basename(df$key)
    return(intersect(keys, present))
  }
  keys[vapply(keys, function(k) tarshare_cas_has_key(store, k), logical(1L))]
}
