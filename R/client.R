#' Connect to a tarshare store
#'
#' Describes a store for [tarshare_run()], [tar_shared()] and the task
#' functions. The description is a plain value: each R process that uses it
#' opens its own connection on first use, so it can travel to `targets`
#' workers and `callr` subprocesses.
#'
#' With `url`, the description names a store served by [tarshare_serve()].
#' With `path` and no `url`, the first use in a process starts a private
#' server on an `inproc://` URL over the store database in `path`. The
#' protocol is the same; only one process can open a path store at a time.
#'
#' Results reach the process through a mirror directory: each object is
#' downloaded once, checked against its content hash and unpacked there.
#'
#' @param url Store URL from [tarshare_serve()].
#' @param path Store directory for a store private to this process.
#' @param mirror Directory for downloaded objects. Defaults to `mirror` in
#'   `path`, or to a directory under [tools::R_user_dir()] for a URL store.
#' @param tls `NULL`, or a list with `ca`, the path to the PEM file of the
#'   certificate authority that signed the server certificate, and optionally
#'   `cert_key` (and `password`) for mutual TLS when the server requires a
#'   client certificate.
#' @param insecure Allow plain `tcp://` to an address other than loopback.
#' @param objects For a path store, `NULL` or a [tarshare_lake()] description.
#' @param timeout Seconds to wait for one store reply.
#' @param poll Seconds between checks while another client computes a key.
#' @param verify Check mirrored file bundles against their recorded hashes
#'   before each use.
#' @return A `tarshare_store` description.
#' @export
tarshare_connect <- function(url = NULL, path = NULL, mirror = NULL, tls = NULL,
                             insecure = FALSE, objects = NULL, timeout = 60,
                             poll = 0.05, verify = TRUE) {
  if (is.null(url) == is.null(path)) {
    stop("Give exactly one of url and path.", call. = FALSE)
  }
  tarshare_seconds(timeout, "timeout", positive = TRUE)
  tarshare_seconds(poll, "poll", positive = TRUE)
  tarshare_flag(verify, "verify")
  if (!is.null(url)) {
    tarshare_string(url, "url")
    tarshare_url_check(url, tls, insecure)
    if (!is.null(objects)) stop("objects applies to a path store.", call. = FALSE)
    if (is.null(mirror)) {
      mirror <- file.path(tools::R_user_dir("tarshare", "cache"), "mirror")
    }
  } else {
    tarshare_string(path, "path")
    if (!is.null(tls)) stop("tls applies to a URL store.", call. = FALSE)
    tarshare_mkdir(path)
    path <- normalizePath(path, winslash = "/")
    if (is.null(mirror)) mirror <- file.path(path, "mirror")
  }
  tarshare_string(mirror, "mirror")
  tarshare_mkdir(mirror)
  store <- list(url = url, path = path, objects = objects,
                mirror = normalizePath(mirror, winslash = "/"), tls = tls,
                timeout = timeout, poll = poll, verify = verify)
  store$id <- digest::digest(store, algo = "sha256")
  structure(store, class = "tarshare_store")
}

#' Disconnect from a store
#'
#' Closes this process's connection to the store. Leases held by the
#' connection are released by the server. For a path store the private
#' server stops too. The description stays usable: the next use reconnects.
#'
#' @param store A [tarshare_connect()] description.
#' @return `NULL`, invisibly.
#' @export
tarshare_disconnect <- function(store) {
  tarshare_store_check(store)
  live <- tarshare_registry[[store$id]]
  if (!is.null(live)) {
    rm(list = store$id, envir = tarshare_registry)
    tarshare_close(live)
  }
  invisible(NULL)
}

#' @export
print.tarshare_store <- function(x, ...) {
  cat("<tarshare_store> ", if (is.null(x$url)) x$path else x$url, "\n", sep = "")
  invisible(x)
}

tarshare_registry <- new.env(parent = emptyenv())
tarshare_client <- new.env(parent = emptyenv())

tarshare_store_check <- function(store) {
  if (!inherits(store, "tarshare_store")) {
    stop("store must be a tarshare_connect() description.", call. = FALSE)
  }
}

tarshare_close <- function(live) {
  if (!identical(live$pid, Sys.getpid())) return(invisible(NULL))
  if (!is.null(live$socket)) {
    try(DBI::dbGetQuery(live$con, sprintf("SELECT ducknng_close_socket(%s::UBIGINT)",
                                          live$socket)), silent = TRUE)
  }
  if (!is.null(live$server)) tarshare_stop(live$server)
  invisible(NULL)
}

tarshare_live <- function(store) {
  live <- tarshare_registry[[store$id]]
  if (!is.null(live) && identical(live$pid, Sys.getpid())) return(live)
  server <- NULL
  url <- store$url
  if (is.null(url)) {
    server <- tarshare_serve(store$path, paste0("inproc://tarshare-", tarshare_nonce()),
                             objects = store$objects)
    url <- server$url
  }
  # Client sockets of one process share one database.
  if (!identical(tarshare_client$pid, Sys.getpid())) {
    tarshare_client$con <- Rducknng::rducknng_connect()
    tarshare_client$pid <- Sys.getpid()
  }
  con <- tarshare_client$con
  live <- list(con = con, server = server, pid = Sys.getpid(), store = store)
  opened <- FALSE
  on.exit(if (!opened) tarshare_close(live), add = TRUE)
  tls_id <- if (is.null(store$tls)) 0 else tarshare_tls_config(con, store$tls, server = FALSE)
  live$socket <- format(DBI::dbGetQuery(
    con, "SELECT (ducknng_open_socket('req')).socket_id AS id")$id, scientific = FALSE)
  dialed <- DBI::dbGetQuery(con, sprintf(
    "SELECT (ducknng_dial_socket(%s::UBIGINT, ?, %.0f, %s::UBIGINT)).ok AS ok",
    live$socket, store$timeout * 1000, format(tls_id, scientific = FALSE)
  ), params = list(url))$ok
  if (!isTRUE(dialed)) {
    tarshare_abort("tarshare_transport_error", paste("Could not reach the store at", url))
  }
  opened <- TRUE
  assign(store$id, live, envir = tarshare_registry)
  live
}

# One request. `fields` become the JSON payload and `body`, a raw vector, is
# sent after it as raw bytes. A reply is decoded from JSON, or returned as a
# raw vector when `raw = TRUE`.
tarshare_rpc <- function(store, method, fields = list(), body = NULL, raw = FALSE) {
  live <- tarshare_live(store)
  binding <- if (length(fields) > 0L) {
    as.character(jsonlite::toJSON(fields, auto_unbox = TRUE, null = "null", digits = NA))
  } else {
    "{}"
  }
  reply <- if (raw) "ducknng_frame_payload(f)" else "ducknng_frame_payload_text(f)"
  call <- if (is.null(body)) "ducknng_encode_rpc_call(?, ?)" else "ducknng_encode_rpc_body_call(?, ?, ?)"
  params <- list(paste0("tarshare_", method), binding)
  if (!is.null(body)) params <- c(params, list(list(body)))
  sql <- sprintf(paste(
    "SELECT ducknng_frame_error_text(f) AS error, %s AS reply FROM",
    "(SELECT ducknng_request_socket_raw(%s::UBIGINT, %s, %.0f) AS f)"
  ), reply, live$socket, call, store$timeout * 1000)
  result <- tryCatch(
    DBI::dbGetQuery(live$con, sql, params = params),
    error = function(error) {
      tarshare_abort("tarshare_transport_error",
                     paste0("Store request '", method, "' failed: ", conditionMessage(error)),
                     parent = error)
    }
  )
  if (!is.na(result$error[[1L]])) {
    if (grepl("SQL method failed", result$error[[1L]], fixed = TRUE)) {
      tarshare_server_error(result$error[[1L]], method)
    }
    tarshare_abort("tarshare_transport_error",
                   paste0("Store request '", method, "' failed: ", result$error[[1L]]))
  }
  value <- result$reply[[1L]]
  if (raw) return(if (is.null(value)) raw(0) else value)
  jsonlite::fromJSON(value, simplifyVector = TRUE)
}

# Request and reply limits are set from this size on the server, so both ends
# agree on how large one chunk may be.
tarshare_chunk_size <- 8 * 1024 * 1024

# An object is a byte stream sent in chunks; its ID is the SHA-256 of the
# concatenated hexadecimal SHA-256 of each chunk, which the server checks.
tarshare_chunks <- function(file) {
  size <- file.size(file)
  n <- max(1, ceiling(size / tarshare_chunk_size))
  input <- file(file, "rb")
  on.exit(close(input), add = TRUE)
  hashes <- character(n)
  for (i in seq_len(n)) {
    hashes[[i]] <- digest::digest(readBin(input, "raw", tarshare_chunk_size),
                                  algo = "sha256", serialize = FALSE)
  }
  list(hash = digest::digest(paste(hashes, collapse = ""), algo = "sha256",
                             serialize = FALSE), n = n)
}

tarshare_upload <- function(store, file) {
  chunks <- tarshare_chunks(file)
  if (isTRUE(tarshare_rpc(store, "have", list(hash = chunks$hash)))) return(chunks$hash)
  input <- file(file, "rb")
  on.exit(close(input), add = TRUE)
  for (seq in seq_len(chunks$n) - 1L) {
    tarshare_rpc(store, "put", list(hash = chunks$hash, seq = seq),
                 body = readBin(input, "raw", tarshare_chunk_size))
  }
  tarshare_rpc(store, "put_end", list(hash = chunks$hash, chunks = chunks$n))
  tarshare_rpc(store, "put_hold", list(hash = chunks$hash))
  chunks$hash
}

# Objects: a 16-digit hexadecimal length, the serialized record, then the bytes
# of each bundle file in `record$bundle$files` order.
tarshare_object_write <- function(record, root = NULL) {
  file <- tempfile("tarshare-object-")
  output <- file(file, "wb")
  on.exit(close(output), add = TRUE)
  header <- serialize(record, NULL, xdr = TRUE, version = 3L)
  writeBin(charToRaw(sprintf("%016x", length(header))), output)
  writeBin(header, output)
  for (path in file.path(root, record$bundle$files)) {
    input <- file(path, "rb")
    tryCatch(
      repeat {
        bytes <- readBin(input, "raw", tarshare_chunk_size)
        if (length(bytes) == 0L) break
        writeBin(bytes, output)
      },
      finally = close(input)
    )
  }
  file
}

tarshare_store_value <- function(store, record, root = NULL) {
  file <- tarshare_object_write(record, root)
  on.exit(unlink(file), add = TRUE)
  tarshare_upload(store, file)
}

# Download an object into the mirror once, check it and unpack its files. A
# `local` object file is the one this client uploaded under that ID, so it is
# unpacked without a download or a second hash.
tarshare_fetch <- function(store, object, local = NULL) {
  if (!grepl("^[0-9a-f]{64}$", object)) tarshare_storage_error("Invalid object ID from the store.")
  entry <- file.path(store$mirror, object)
  if (file.exists(file.path(entry, ".complete"))) {
    record <- tryCatch(readRDS(file.path(entry, "record.rds")), error = function(error) NULL)
    if (is.list(record) && (is.null(record$bundle) ||
        tarshare_bundle_valid(entry, record$bundle, store$verify))) {
      return(list(record = record, path = entry))
    }
    unlink(entry, recursive = TRUE)
  }
  stage <- tempfile(".stage-", tmpdir = store$mirror)
  tarshare_mkdir(stage)
  on.exit(unlink(stage, recursive = TRUE), add = TRUE)
  file <- if (is.null(local)) tarshare_download(store, object, stage) else local
  if (is.null(local) && !identical(tarshare_chunks(file)$hash, object)) {
    tarshare_storage_error(paste("Downloaded object does not match its ID:", object))
  }
  record <- tarshare_object_unpack(file, stage)
  if (is.null(local)) unlink(file)
  saveRDS(record, file.path(stage, "record.rds"))
  file.create(file.path(stage, ".complete"))
  if (!file.rename(stage, entry) && !file.exists(file.path(entry, ".complete"))) {
    tarshare_storage_error("Could not place a downloaded object in the mirror.")
  }
  list(record = readRDS(file.path(entry, "record.rds")), path = entry)
}

tarshare_download <- function(store, object, stage) {
  file <- file.path(stage, "object")
  stat <- tarshare_rpc(store, "stat", list(hash = object))
  if (!isTRUE(stat$chunks > 0)) tarshare_storage_error(paste("Missing object", object))
  output <- file(file, "wb")
  on.exit(close(output), add = TRUE)
  for (seq in seq_len(stat$chunks) - 1L) {
    writeBin(tarshare_rpc(store, "get", list(hash = object, seq = seq), raw = TRUE), output)
  }
  file
}

tarshare_object_unpack <- function(file, stage) {
  input <- file(file, "rb")
  on.exit(close(input), add = TRUE)
  header_len_bytes <- readBin(input, "raw", 16L)
  if (length(header_len_bytes) != 16L) {
    tarshare_storage_error("A downloaded object is truncated.")
  }
  header_len <- strtoi(rawToChar(header_len_bytes), 16L)
  if (is.na(header_len) || header_len <= 0L) {
    tarshare_storage_error("A downloaded object has an invalid header length.")
  }
  header <- readBin(input, "raw", header_len)
  if (length(header) != header_len) {
    tarshare_storage_error("A downloaded object is truncated.")
  }
  record <- unserialize(header)
  bundle <- record$bundle
  if (is.null(bundle)) return(record)
  root <- file.path(stage, "files")
  for (dir in c("", bundle$directories)) tarshare_mkdir(file.path(root, dir))
  for (i in seq_along(bundle$files)) {
    output <- file(file.path(root, bundle$files[[i]]), "wb")
    tryCatch({
      remaining <- bundle$sizes[[i]]
      while (remaining > 0) {
        bytes <- readBin(input, "raw", min(remaining, tarshare_chunk_size))
        if (length(bytes) == 0L) tarshare_storage_error("A downloaded object is truncated.")
        writeBin(bytes, output)
        remaining <- remaining - length(bytes)
      }
    }, finally = close(output))
  }
  if (!tarshare_bundle_valid(stage, bundle, TRUE)) {
    tarshare_storage_error("A downloaded file bundle does not match its record.")
  }
  record
}

tarshare_deliver <- function(store, fetched, localize) {
  record <- fetched$record
  if (identical(record$format, "rds")) return(record$value)
  path <- fetched$path
  if (localize) {
    bundle <- record$bundle
    covered <- vapply(bundle$files, function(file) {
      any(bundle$paths == "" | file == bundle$paths |
          startsWith(file, paste0(bundle$paths, "/")))
    }, logical(1))
    if (!all(covered)) {
      stop("Nonlocal file targets must return the bundle directory or every sidecar.",
           call. = FALSE)
    }
    path <- tempfile("tarshare-export-")
    tarshare_copy_path(file.path(fetched$path, "files"), file.path(path, "files"))
  }
  tarshare_bundle_paths(path, record$bundle)
}

tarshare_copy_path <- function(from, to) {
  if (!file.exists(from)) tarshare_storage_error(paste("Missing source:", from))
  link <- Sys.readlink(from)
  if (!is.na(link) && nzchar(link)) {
    stop("Cached file bundles cannot contain symbolic links.", call. = FALSE)
  }
  if (!dir.exists(from)) {
    tarshare_mkdir(dirname(to))
    if (!file.copy(from, to, copy.mode = TRUE, copy.date = TRUE)) {
      tarshare_storage_error(paste("Could not copy file:", from))
    }
    return(invisible(to))
  }
  inventory <- tarshare_scan_bundle(from)
  tarshare_mkdir(to)
  for (dir in tarshare_relative(inventory$directories, from)) {
    tarshare_mkdir(file.path(to, dir))
  }
  relative <- tarshare_relative(inventory$files, from)
  for (i in seq_along(relative)) {
    if (!file.copy(inventory$files[[i]], file.path(to, relative[[i]]),
                   copy.mode = TRUE, copy.date = TRUE)) {
      tarshare_storage_error("Could not copy a bundle file.")
    }
  }
  invisible(to)
}
