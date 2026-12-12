#' Connect to a tarshare v2 store
#'
#' Every handle connects to a ducknng coordinator with connection-scoped leases.
#' A directory path starts or joins a persistent coordinator on the local host.
#' The coordinator survives client disconnection and the launching R session.
#' Stop it explicitly with `tarshare_stop(path)`.
#'
#' Use a served URL for clients on multiple hosts. Configure local or S3 blob
#' storage with [tarshare_serve()].
#'
#' @param target Served URL, local directory path, or a `tarshare_server` object
#'   returned by [tarshare_serve()].
#' @param mirror Local directory where downloaded `format = "file"` results and
#'   cached artifacts are materialized. Defaults to a per-store cache under
#'   `tools::R_user_dir("tarshare", "cache")` (or `<target>/.mirror` for local
#'   directories).
#' @param owner Default retention owner for this handle (see [tarshare_owner()]).
#'   `NULL` disables automatic pinning on reads/writes unless an explicit owner
#'   is passed per call.
#' @param tls Optional client TLS/mTLS list (`ca`, plus optional `cert_key` and
#'   `password` for mutual TLS) when connecting to `tls+tcp://`.
#' @param obj_options Optional named list of `ducknng_obj_register()` options
#'   (`endpoint`, `region`, `access_key`, `secret_key`, `session_token`,
#'   `path_style`, `tls_config_id`) for direct client transfers against a server
#'   with an S3 blob root. Clients can instead relay bytes without credentials.
#' @param timeout Request and local startup timeout in seconds (default `30`).
#' @param inline_max_bytes Maximum byte size stored inline in the control plane
#'   (default `262144L` = 256 KiB). Sets the limit when starting a directory
#'   coordinator. Joining an existing coordinator uses its configured limit.
#' @param mirror_max_bytes Maximum total bytes retained in the local client
#'   mirror before automatic LRU pruning (default `Inf`).
#' @param insecure Allow plain `tcp://` connections to non-loopback hosts
#'   (default `FALSE`).
#' @return A `tarshare_store` object.
#' @export
tarshare_connect <- function(target,
                             mirror = NULL,
                             owner = NULL,
                             tls = NULL,
                             obj_options = NULL,
                             timeout = 30,
                             inline_max_bytes = TARSHARE_INLINE_MAX,
                             mirror_max_bytes = Inf,
                             insecure = FALSE) {
  if (inherits(target, "tarshare_server")) {
    target <- target$url
  }
  tarshare_string(target, "target")
  tarshare_seconds(timeout, "timeout", positive = TRUE)
  tarshare_flag(insecure, "insecure")
  inline_max_bytes <- tarshare_count(inline_max_bytes, "inline_max_bytes", min = 0L)
  mirror_max_bytes <- tarshare_bytes_limit(mirror_max_bytes, "mirror_max_bytes")
  if (!is.null(owner)) tarshare_string(owner, "owner")

  is_rpc <- grepl("^(tcp|tls\\+tcp|ipc|inproc)://", target)
  is_s3 <- grepl("^s3://", target, ignore.case = TRUE)

  if (is_rpc) {
    tarshare_url_check(target, tls, insecure = insecure)
    if (is.null(mirror)) {
      mirror <- file.path(tools::R_user_dir("tarshare", "cache"),
                          paste0("mirror-", substr(digest::digest(target, algo = "sha256"), 1L, 12L)))
    }
    tarshare_mkdir(mirror)
    mirror <- normalizePath(mirror, winslash = "/")
    con <- Rducknng::rducknng_connect()
    connected <- FALSE
    sock <- NULL
    on.exit({
      if (!connected && DBI::dbIsValid(con)) {
        if (!is.null(sock)) {
          try(DBI::dbGetQuery(con, sprintf("SELECT ducknng_close_socket(%s::UBIGINT)",
                                           format(sock, scientific = FALSE))), silent = TRUE)
        }
        try(DBI::dbDisconnect(con, shutdown = TRUE), silent = TRUE)
      }
    }, add = TRUE)
    tls_id <- if (is.null(tls)) 0 else tarshare_tls_config(con, tls, server = FALSE)
    sock <- tarshare_dial_req(con, target, timeout, tls_id)

    store <- structure(
      list(
        target = target,
        url = target,
        con = con,
        socket_id = sock,
        tls_id = tls_id,
        tls = tls,
        obj_options = obj_options,
        insecure = insecure,
        mirror = mirror,
        mirror_max_bytes = mirror_max_bytes,
        owner = owner,
        timeout = timeout,
        inline_max_bytes = inline_max_bytes,
        client_id = paste0("c-", Sys.getpid(), "-", tarshare_rand_hex(6L)),
        direct_obj_name = NULL,
        obj_root = NULL,
        obj_is_s3 = FALSE
      ),
      class = "tarshare_store"
    )
    info <- tarshare_store_call(store, "info")
    store$inline_max_bytes <- as.integer(info$inline_max_bytes %||% inline_max_bytes)
    store$instance_token <- info$instance_token
    store$obj_root <- info$obj_root
    store$obj_is_s3 <- isTRUE(info$obj_is_s3)

    # Enable direct ducknng_obj_* fast path only when S3 options are given or the local
    # blob directory carries the server's matching .tarshare-instance token.
    if (!is.null(store$obj_root) && nzchar(store$obj_root)) {
      can_direct <- if (store$obj_is_s3) {
        !is.null(obj_options)
      } else {
        inst_file <- file.path(store$obj_root, ".tarshare-instance")
        dir.exists(store$obj_root) &&
          !is.null(info$instance_token) && nzchar(info$instance_token) &&
          file.exists(inst_file) &&
          identical(tryCatch(readLines(inst_file, n = 1L, warn = FALSE), error = function(e) ""),
                    info$instance_token)
      }
      if (can_direct) {
        dname <- tarshare_next_obj_name("ts_direct")
        ok_reg <- tryCatch({
          if (is.null(obj_options)) {
            DBI::dbGetQuery(con, "SELECT ducknng_obj_register(?, ?)", params = list(dname, store$obj_root))
          } else {
            DBI::dbGetQuery(con, "SELECT ducknng_obj_register(?, ?, ?)",
                            params = list(dname, store$obj_root,
                                          as.character(jsonlite::toJSON(obj_options, auto_unbox = TRUE))))
          }
          TRUE
        }, error = function(e) FALSE)
        if (ok_reg) store$direct_obj_name <- dname
      }
    }
    connected <- TRUE
    return(store)
  }

  if (is_s3) {
    stop("Use tarshare_serve(obj_root = target) for S3 blob storage, then connect to its URL.",
         call. = FALSE)
  }
  if (grepl("^[[:alpha:]][[:alnum:]+.-]*://", target)) {
    stop("Unsupported tarshare URL: ", target, call. = FALSE)
  }
  if (!is.null(tls) || !is.null(obj_options)) {
    stop("Configure TLS and blob options on tarshare_serve(); directory connections use local storage.",
         call. = FALSE)
  }
  tarshare_mkdir(target)
  path <- normalizePath(target, winslash = "/")
  endpoint <- tarshare_local_start(path, timeout, inline_max_bytes)
  store <- tarshare_connect(
    endpoint$url, mirror = mirror %||% file.path(path, ".mirror"), owner = owner,
    timeout = timeout, inline_max_bytes = inline_max_bytes,
    mirror_max_bytes = mirror_max_bytes
  )
  if (!identical(store$instance_token, endpoint$instance_token)) {
    tarshare_disconnect(store)
    tarshare_storage_error("Local coordinator changed during connection; reconnect to the directory.")
  }
  store$target <- path
  store
}

#' Disconnect a tarshare store handle
#'
#' Releases the client connection (immediately releasing any held server leases
#' and holds) and frees underlying DuckDB/NNG resources.
#'
#' @param store A `tarshare_store` object from [tarshare_connect()].
#' @return `NULL`, invisibly.
#' @export
tarshare_disconnect <- function(store) {
  if (!inherits(store, "tarshare_store")) {
    stop("store must be a tarshare_store object.", call. = FALSE)
  }
  con <- store$con
  if (!is.null(con) && DBI::dbIsValid(con)) {
    if (!is.null(store$socket_id)) {
      try(DBI::dbGetQuery(con, sprintf("SELECT ducknng_close_socket(%s::UBIGINT)",
                                       format(store$socket_id, scientific = FALSE))), silent = TRUE)
    }
    if (!is.null(store$direct_obj_name)) {
      try(DBI::dbGetQuery(con, "SELECT ducknng_obj_unregister(?)",
                          params = list(store$direct_obj_name)), silent = TRUE)
    }
    try(DBI::dbDisconnect(con, shutdown = TRUE), silent = TRUE)
  }
  invisible(NULL)
}

#' Return the store target URI or local mirror path
#'
#' @param store A `tarshare_store` object.
#' @param what Either `"target"` (default) or `"mirror"`.
#' @return A single character string.
#' @export
tarshare_path <- function(store, what = c("target", "mirror")) {
  if (!inherits(store, "tarshare_store")) {
    stop("store must be a tarshare_store object.", call. = FALSE)
  }
  what <- match.arg(what)
  if (what == "mirror") store$mirror else store$target
}

#' Register or retrieve the session default tarshare store
#'
#' Using a session default store (or environment variables `TARSHARE_URL` /
#' `TARSHARE_STORE`) lets [tar_shared()] targets stay independent of transport
#' URLs, mirrors, and credentials so `_targets/meta/meta` never embeds secrets
#' or invalidates when moving between directory and served connections.
#'
#' @param store A `tarshare_store` object, or `NULL` to clear the session default.
#' @return For `tarshare_use_store()`, the previous default store invisibly. For
#'   `tarshare_default_store()`, the active `tarshare_store` object.
#' @export
tarshare_use_store <- function(store = NULL) {
  if (!is.null(store) && !inherits(store, "tarshare_store")) {
    stop("store must be NULL or a tarshare_store object.", call. = FALSE)
  }
  prev <- .tarshare_state$default_store
  .tarshare_state$default_store <- store
  invisible(prev)
}

#' @rdname tarshare_use_store
#' @export
tarshare_default_store <- function() {
  st <- .tarshare_state$default_store
  if (!is.null(st)) return(st)
  env_target <- Sys.getenv("TARSHARE_URL", unset = "")
  if (!nzchar(env_target)) {
    env_target <- Sys.getenv("TARSHARE_STORE", unset = "")
  }
  if (nzchar(env_target)) {
    env_mirror <- Sys.getenv("TARSHARE_MIRROR", unset = "")
    env_owner <- Sys.getenv("TARSHARE_OWNER", unset = "")
    st <- tarshare_connect(
      target = env_target,
      mirror = if (nzchar(env_mirror)) env_mirror else NULL,
      owner = if (nzchar(env_owner)) env_owner else NULL
    )
    .tarshare_state$default_store <- st
    return(st)
  }
  tarshare_storage_error(
    "No tarshare store supplied and no session default set; pass `store`, call tarshare_use_store(), or set TARSHARE_URL / TARSHARE_STORE."
  )
}

tarshare_resolve_store <- function(store = NULL) {
  if (is.null(store)) return(tarshare_default_store())
  if (inherits(store, "tarshare_store")) return(store)
  if (inherits(store, "tarshare_server") || is.character(store)) {
    return(tarshare_connect(store))
  }
  stop("store must be a tarshare_store, tarshare_server, URL/path, or NULL.", call. = FALSE)
}

#' @export
print.tarshare_store <- function(x, ...) {
  cat("<tarshare_store> ", x$target,
      "\n  mirror: ", x$mirror,
      if (!is.null(x$owner)) paste0("\n  owner:  ", x$owner) else "",
      "\n", sep = "")
  invisible(x)
}

# Dial a persistent NNG REQ socket so server leases live exactly as long as this client pipe.
tarshare_dial_req <- function(con, url, timeout, tls_id) {
  opened <- DBI::dbGetQuery(con, "SELECT ducknng_open_socket('req') AS r")$r
  if (!isTRUE(opened$ok[[1L]])) {
    tarshare_storage_error(paste("Could not open NNG socket:", opened$error[[1L]]))
  }
  sock <- opened$socket_id[[1L]]
  dialed <- DBI::dbGetQuery(
    con,
    sprintf(
      "SELECT ducknng_dial_socket(%s::UBIGINT, ?, %d, %s::UBIGINT) AS r",
      format(sock, scientific = FALSE), tarshare_timeout_ms(timeout), format(tls_id, scientific = FALSE)
    ),
    params = list(url)
  )$r
  if (!isTRUE(dialed$ok[[1L]])) {
    try(DBI::dbGetQuery(con, sprintf("SELECT ducknng_close_socket(%s::UBIGINT)",
                                     format(sock, scientific = FALSE))), silent = TRUE)
    tarshare_storage_error(paste0("Could not connect to tarshare server at ", url, ": ", dialed$error[[1L]]))
  }
  sock
}

# All metadata operations use the coordinator protocol.
tarshare_store_call <- function(store, verb, params = list(), body = NULL, raw_reply = FALSE) {
  payload_json <- if (length(params) == 0L) {
    "{}"
  } else {
    as.character(jsonlite::toJSON(params, auto_unbox = TRUE, null = "null", digits = 17L))
  }
  method <- paste0("ts_", verb)
  timeout_ms <- tarshare_timeout_ms(store$timeout)
  con <- store$con
  sock_str <- format(store$socket_id, scientific = FALSE)

  frame <- if (is.null(body)) {
    DBI::dbGetQuery(
      con,
      sprintf(
        "SELECT ducknng_request_socket_raw(%s::UBIGINT, ducknng_encode_rpc_call(?, ?), %d) AS f",
        sock_str, timeout_ms
      ),
      params = list(method, payload_json)
    )$f[[1L]]
  } else {
    DBI::dbGetQuery(
      con,
      sprintf(
        "SELECT ducknng_request_socket_raw(%s::UBIGINT, ducknng_encode_rpc_body_call(?, ?, ?), %d) AS f",
        sock_str, timeout_ms
      ),
      params = list(method, payload_json, list(body))
    )$f[[1L]]
  }

  dec <- DBI::dbGetQuery(con, "SELECT * FROM ducknng_decode_frame(?)", params = list(list(frame)))
  if (identical(dec$type_name[[1L]], "error") || dec$status[[1L]] != 0L || !isTRUE(dec$ok[[1L]])) {
    err_txt <- dec$error[[1L]]
    if (is.na(err_txt) || !nzchar(err_txt)) err_txt <- dec$payload_text[[1L]]
    if (is.na(err_txt) || !nzchar(err_txt)) err_txt <- rawToChar(dec$payload[[1L]])
    tarshare_server_error(err_txt, verb)
  }
  if (raw_reply) return(dec$payload[[1L]])
  txt <- dec$payload_text[[1L]]
  if (is.na(txt) || !nzchar(txt)) return(NULL)
  jsonlite::fromJSON(txt, simplifyVector = FALSE)
}

# Upload a packed artifact (file_path) to the store CAS (direct ducknng_obj_put_file or RPC chunks).
tarshare_store_upload_artifact <- function(store, packed) {
  if (!is.null(packed$inline)) return(invisible(packed$artifact_id))
  aid <- packed$artifact_id
  obj_key <- tarshare_obj_blob_key(aid)

  # RPC server: check existence first (also places upload_hold atomically if already present!)
  have <- tarshare_store_call(store, "have_artifact", list(artifact_id = aid))
  if (isTRUE(have$exists)) return(invisible(aid))

  # Fast path: direct ducknng_obj_put_file -> commit_artifact (0 bytes through RPC!)
  if (!is.null(store$direct_obj_name)) {
    q <- sprintf(
      "SELECT ducknng_obj_put_file(%s, %s, %s, '*', NULL) AS r",
      tarshare_sql_quote(store$direct_obj_name), tarshare_sql_quote(obj_key),
      tarshare_sql_quote(packed$file_path)
    )
    res <- DBI::dbGetQuery(store$con, q)$r
    if (isTRUE(res$ok) || isTRUE(res$conflict)) {
      tarshare_store_call(store, "commit_artifact", list(
        artifact_id = aid, obj_key = obj_key, format = packed$format
      ))
      return(invisible(aid))
    }
  }

  # Relay path: stream 4 MiB chunks via NNG RPC -> server ducknng_obj_put (handles 0-byte files!)
  in_con <- file(packed$file_path, "rb")
  on.exit(close(in_con), add = TRUE)
  seq_i <- 0L
  repeat {
    buf <- readBin(in_con, what = "raw", n = TARSHARE_CHUNK_BYTES)
    if (length(buf) == 0L) {
      if (seq_i == 0L) {
        tarshare_store_call(store, "put_chunk", list(artifact_id = aid, seq = 0L), body = raw(0L))
      }
      break
    }
    tarshare_store_call(store, "put_chunk", list(artifact_id = aid, seq = seq_i), body = buf)
    seq_i <- seq_i + 1L
  }
  tarshare_store_call(store, "put_commit", list(
    artifact_id = aid, format = packed$format
  ))
  invisible(aid)
}

# Fetch an artifact (inline or CAS) and materialize as R value or mirror file paths.
# Releases connection-scoped read_hold on RPC server once download completes.
tarshare_store_fetch_result <- function(store, format, artifact_id = NULL,
                                        result_inline = NULL, size_bytes = 0) {
  if (!is.null(result_inline) && nzchar(result_inline)) {
    raw_b <- tarshare_base64_decode(result_inline)
    return(tarshare_unpack_rds_raw(raw_b))
  }
  if (is.null(artifact_id) || !nzchar(artifact_id)) {
    tarshare_storage_error("Result has neither inline payload nor artifact_id.")
  }
  on.exit(
    try(tarshare_store_call(store, "release_hold", list(artifact_id = artifact_id, kind = "read")),
        silent = TRUE),
    add = TRUE
  )

  # Check local mirror hit first for format = "file"
  if (identical(format, "file")) {
    tarshare_valid_sha256(artifact_id)
    prefix <- substr(artifact_id, 1L, 2L)
    dest_dir <- file.path(store$mirror, prefix, artifact_id)
    ready_file <- file.path(dest_dir, ".tarshare-ready")
    if (file.exists(ready_file)) {
      rels <- tarshare_read_ready_file(ready_file)
      tarshare_mirror_touch(dest_dir)
      return(normalizePath(file.path(dest_dir, rels), winslash = "/", mustWork = FALSE))
    }
  }

  # Download artifact bytes to a temporary local file
  tmp <- tempfile("tarshare-dl-")
  on.exit(unlink(tmp), add = TRUE)
  obj_key <- tarshare_obj_blob_key(artifact_id)

  downloaded <- FALSE
  if (!is.null(store$direct_obj_name)) {
    q <- sprintf(
      "SELECT ducknng_obj_get_file(%s, %s, %s) AS r",
      tarshare_sql_quote(store$direct_obj_name), tarshare_sql_quote(obj_key),
      tarshare_sql_quote(tmp)
    )
    res <- tryCatch(DBI::dbGetQuery(store$con, q)$r, error = function(e) NULL)
    if (!is.null(res) && isTRUE(res$found)) {
      if (!identical(res$sha256[[1L]], artifact_id)) {
        tarshare_storage_error(paste("Artifact SHA-256 mismatch on direct fetch:", artifact_id))
      }
      downloaded <- TRUE
    }
  }

  if (!downloaded) {
    # Relay download via 4 MiB chunks
    out_con <- file(tmp, "wb")
    tryCatch({
      offset <- 0
      total <- as.numeric(size_bytes %||% 0)
      repeat {
        take <- if (total > 0) min(TARSHARE_CHUNK_BYTES, total - offset) else TARSHARE_CHUNK_BYTES
        if (take <= 0) break
        chunk <- tarshare_store_call(
          store, "get_chunk",
          list(artifact_id = artifact_id, offset = offset, length = as.integer(take)),
          raw_reply = TRUE
        )
        if (length(chunk) == 0L) break
        writeBin(chunk, out_con)
        offset <- offset + length(chunk)
        if (total > 0 && offset >= total) break
        if (length(chunk) < take) break
      }
    }, finally = close(out_con))
    got_sha <- tarshare_vfs_sha256_file(tmp)
    if (!identical(got_sha, artifact_id)) {
      tarshare_storage_error(paste("Artifact SHA-256 mismatch on relay fetch:", artifact_id))
    }
  }

  if (identical(format, "file")) {
    paths <- tarshare_unpack_files(tmp, artifact_id, store$mirror)
    if (is.finite(store$mirror_max_bytes)) {
      try(tarshare_mirror_prune(store, max_bytes = store$mirror_max_bytes), silent = TRUE)
    }
    return(paths)
  }
  tarshare_unpack_rds_file(tmp)
}
