# Real R object normalization and streaming 64-bit CAS artifact packing.

TARSHARE_INLINE_MAX <- 262144L   # 256 KiB inline threshold
TARSHARE_CHUNK_BYTES <- 4194304L # 4 MiB streaming I/O buffer
TARSHARE_BUNDLE_MAGIC <- charToRaw("TSAR0002")

tarshare_is_raw_live <- function(x) {
  typeof(x) %in% c("externalptr", "weakref") || inherits(x, "connection")
}

# Sanitize an R value before serialization or fingerprinting:
# - Strips data.table's `.internal.selfref` externalptr (re-allocated on restore)
# - Allows formula/terms/lm/glm/ggplot environments cleanly
# - Rejects raw live connections, weakrefs, and non-data.table externalptrs
tarshare_sanitize_value <- function(x, for_fingerprint = FALSE, seen = new.env(parent = emptyenv())) {
  if (is.null(x)) return(NULL)
  if (inherits(x, "connection") || typeof(x) == "weakref") {
    tarshare_identity_error(paste0("Unsupported live R object of type '", typeof(x), "'."))
  }
  if (typeof(x) == "externalptr") {
    tarshare_identity_error("Unsupported externalptr outside data.table .internal.selfref.")
  }

  # Strip data.table internal externalptr safely
  if (inherits(x, "data.table") && !is.null(attr(x, ".internal.selfref", exact = TRUE))) {
    x <- structure(x, .internal.selfref = NULL)
    if (!for_fingerprint) {
      attr(x, ".tarshare_dt") <- TRUE
    }
  }

  # Formulas / model terms carry an enclosing environment that differs across
  # sessions even for identical expressions; drop env noise for fingerprinting
  # while keeping the expression & attributes intact.
  if (for_fingerprint && (inherits(x, "formula") || inherits(x, "terms"))) {
    environment(x) <- emptyenv()
  }
  if (for_fingerprint && (inherits(x, "lm") || inherits(x, "glm"))) {
    if (!is.null(x$terms)) environment(x$terms) <- emptyenv()
    if (!is.null(attr(x$model, "terms"))) environment(attr(x$model, "terms")) <- emptyenv()
  }
  if (for_fingerprint && inherits(x, "ggplot")) {
    if (!is.null(x$plot_env)) x$plot_env <- emptyenv()
  }

  if (typeof(x) == "environment") {
    if (for_fingerprint) {
      if (identical(x, emptyenv()) || identical(x, baseenv()) || identical(x, globalenv())) {
        return(list(.tarshare_env = environmentName(x)))
      }
      if (isNamespace(x)) {
        return(list(.tarshare_ns = getNamespaceName(x)))
      }
      return(list(.tarshare_env = "local"))
    }
    return(x)
  }

  # Recurse through lists and attributes without copying atomic vectors
  attrs <- attributes(x)
  if (!is.null(attrs)) {
    changed <- FALSE
    for (nm in names(attrs)) {
      if (identical(nm, ".internal.selfref")) {
        attrs[[nm]] <- NULL
        changed <- TRUE
      } else if (for_fingerprint && identical(nm, ".Environment")) {
        attrs[[nm]] <- emptyenv()
        changed <- TRUE
      } else if (tarshare_is_raw_live(attrs[[nm]]) ||
                 typeof(attrs[[nm]]) %in% c("list", "pairlist", "environment") ||
                 inherits(attrs[[nm]], "data.table") ||
                 inherits(attrs[[nm]], "formula") ||
                 inherits(attrs[[nm]], "terms")) {
        attrs[[nm]] <- tarshare_sanitize_value(attrs[[nm]], for_fingerprint = for_fingerprint, seen = seen)
        changed <- TRUE
      }
    }
    if (changed) attributes(x) <- attrs
  }

  if (is.list(x) && !is.pairlist(x)) {
    n <- length(x)
    if (n > 0L) {
      for (i in seq_len(n)) {
        el <- x[[i]]
        if (!is.null(el) && (tarshare_is_raw_live(el) || is.list(el) ||
            typeof(el) == "environment" || inherits(el, "data.table") ||
            inherits(el, "formula") || inherits(el, "terms") ||
            inherits(el, "lm") || inherits(el, "glm") || inherits(el, "ggplot") ||
            !is.null(attributes(el)))) {
          x[[i]] <- tarshare_sanitize_value(el, for_fingerprint = for_fingerprint, seen = seen)
        }
      }
    }
  }
  x
}

# Restore data.table over-allocation pointer after deserialization.
tarshare_restore_value <- function(x) {
  if (is.null(x)) return(NULL)
  if (inherits(x, "data.table")) {
    attr(x, ".tarshare_dt") <- NULL
    if (requireNamespace("data.table", quietly = TRUE)) {
      x <- data.table::setalloccol(x)
    }
    return(x)
  }
  if (is.list(x) && !is.data.frame(x)) {
    for (i in seq_along(x)) {
      el <- x[[i]]
      if (inherits(el, "data.table") || is.list(el)) {
        x[[i]] <- tarshare_restore_value(el)
      }
    }
  }
  x
}

tarshare_vfs_sha256_file <- function(path) {
  con <- tarshare_local_con()
  res <- DBI::dbGetQuery(con, paste0("SELECT ducknng_vfs_sha256(", tarshare_sql_quote(path), ") AS h"))
  res$h$sha256[[1L]]
}

# Pack an R value for storage.
# - If serialized size <= inline_max_bytes: returns inline raw bytes (0 temp files!).
# - Otherwise: writes once directly to a staged .rds file and computes SHA-256 via VFS.
tarshare_pack_rds <- function(value, inline_max_bytes = TARSHARE_INLINE_MAX, compress = FALSE) {
  clean <- tarshare_sanitize_value(value, for_fingerprint = FALSE)
  raw_bytes <- tryCatch(
    serialize(clean, NULL, version = 3L),
    error = function(e) tarshare_storage_error(paste("Failed to serialize R value:", conditionMessage(e)), parent = e)
  )
  nbytes <- as.numeric(length(raw_bytes))
  sha <- digest::digest(raw_bytes, algo = "sha256", serialize = FALSE)
  if (nbytes <= inline_max_bytes) {
    return(list(
      format = "rds",
      artifact_id = sha,
      size_bytes = nbytes,
      inline = raw_bytes,
      file_path = NULL
    ))
  }
  tmp <- tempfile("tarshare-rds-", fileext = ".rds")
  con_f <- file(tmp, "wb")
  on.exit(try(close(con_f), silent = TRUE), add = TRUE)
  writeBin(raw_bytes, con_f)
  close(con_f)
  on.exit(NULL)
  list(
    format = "rds",
    artifact_id = sha,
    size_bytes = nbytes,
    inline = NULL,
    file_path = tmp
  )
}

tarshare_unpack_rds_raw <- function(raw_bytes) {
  val <- unserialize(raw_bytes)
  tarshare_restore_value(val)
}

tarshare_unpack_rds_file <- function(path) {
  sz <- file.info(path)$size
  con_f <- file(path, "rb")
  on.exit(close(con_f), add = TRUE)
  raw_bytes <- readBin(con_f, what = "raw", n = sz)
  tarshare_restore_value(unserialize(raw_bytes))
}

# Validate and collect relative file paths for format = "file" results.
tarshare_collect_result_files <- function(paths) {
  if (!is.character(paths) || length(paths) == 0L || anyNA(paths) || !all(nzchar(paths))) {
    tarshare_storage_error("A format = 'file' result must be a nonempty character vector of file paths.")
  }
  out <- list()
  idx <- 0L
  for (p in paths) {
    if (!file.exists(p)) {
      tarshare_storage_error(paste("Result file does not exist:", p))
    }
    if (dir.exists(p)) {
      root_norm <- normalizePath(p, winslash = "/", mustWork = TRUE)
      base_name <- basename(root_norm)
      subs <- sort(list.files(root_norm, recursive = TRUE, all.files = TRUE, no.. = TRUE))
      if (length(subs) == 0L) {
        tarshare_storage_error(paste("Result directory is empty:", p))
      }
      for (s in subs) {
        full <- file.path(root_norm, s)
        if (!dir.exists(full)) {
          idx <- idx + 1L
          out[[idx]] <- list(src = full, rel = paste0(base_name, "/", s))
        }
      }
    } else {
      idx <- idx + 1L
      out[[idx]] <- list(
        src = normalizePath(p, winslash = "/", mustWork = TRUE),
        rel = basename(p)
      )
    }
  }
  rels <- vapply(out, `[[`, character(1L), "rel")
  if (anyDuplicated(rels)) {
    # Disambiguate colliding basenames from different directories deterministically
    for (i in seq_along(out)) {
      if (sum(rels == rels[[i]]) > 1L) {
        out[[i]]$rel <- sprintf("item_%04d/%s", i, out[[i]]$rel)
      }
    }
  }
  out
}

# Stream-pack files into a 64-bit-safe TSAR0002 bundle (constant O(1) memory!).
# Format: [8B magic "TSAR0002"][4B manifest_len uint32 LE][manifest JSON][raw file bytes...]
tarshare_pack_files <- function(paths) {
  entries <- tarshare_collect_result_files(paths)
  manifest_files <- vector("list", length(entries))
  for (i in seq_along(entries)) {
    info <- file.info(entries[[i]]$src)
    sha <- tarshare_vfs_sha256_file(entries[[i]]$src)
    manifest_files[[i]] <- list(
      rel = entries[[i]]$rel,
      size = as.numeric(info$size),
      sha256 = sha,
      mode = as.integer(info$mode)
    )
  }
  manifest_json <- jsonlite::toJSON(
    list(version = 2L, files = manifest_files),
    auto_unbox = TRUE, digits = NA
  )
  manifest_raw <- charToRaw(enc2utf8(as.character(manifest_json)))
  tmp <- tempfile("tarshare-bundle-", fileext = ".tsar")
  out_con <- file(tmp, "wb")
  ok <- FALSE
  on.exit({
    try(close(out_con), silent = TRUE)
    if (!ok) unlink(tmp)
  }, add = TRUE)

  writeBin(TARSHARE_BUNDLE_MAGIC, out_con)
  writeBin(as.integer(length(manifest_raw)), out_con, size = 4L, endian = "little")
  writeBin(manifest_raw, out_con)

  for (i in seq_along(entries)) {
    in_con <- file(entries[[i]]$src, "rb")
    tryCatch({
      repeat {
        buf <- readBin(in_con, what = "raw", n = TARSHARE_CHUNK_BYTES)
        if (length(buf) == 0L) break
        writeBin(buf, out_con)
      }
    }, finally = close(in_con))
  }
  close(out_con)
  ok <- TRUE
  on.exit(NULL)

  bundle_sha <- tarshare_vfs_sha256_file(tmp)
  bundle_size <- as.numeric(file.info(tmp)$size)
  list(
    format = "file",
    artifact_id = bundle_sha,
    size_bytes = bundle_size,
    inline = NULL,
    file_path = tmp
  )
}

# Validate relative path inside bundle against path traversal.
tarshare_safe_relpath <- function(rel) {
  if (!is.character(rel) || length(rel) != 1L || !nzchar(rel)) {
    tarshare_storage_error("Invalid empty path inside file bundle.")
  }
  if (grepl("^(/|[A-Za-z]:)", rel) || grepl("(^|/)\\.\\.(/|$)", rel) || grepl("\\\\", rel)) {
    tarshare_storage_error(paste("Unsafe path inside file bundle:", rel))
  }
  rel
}

# Touch mirror entry for LRU tracking.
tarshare_mirror_touch <- function(entry_dir) {
  atime_file <- file.path(entry_dir, ".tarshare-atime")
  try(writeLines(format(tarshare_now_ms(), scientific = FALSE), atime_file), silent = TRUE)
}

# Materialize a TSAR0002 bundle atomically into `<mirror>/<aa>/<artifact_id>/`
# and return the materialized paths (with .tarshare-ready marker & .tarshare-atime).
tarshare_unpack_files <- function(bundle_path, artifact_id, mirror) {
  tarshare_mkdir(mirror)
  prefix <- substr(artifact_id, 1L, 2L)
  dest_dir <- file.path(mirror, prefix, artifact_id)
  ready_file <- file.path(dest_dir, ".tarshare-ready")

  if (file.exists(ready_file)) {
    rels <- readLines(ready_file, warn = FALSE)
    tarshare_mirror_touch(dest_dir)
    return(normalizePath(file.path(dest_dir, rels), winslash = "/", mustWork = FALSE))
  }

  in_con <- file(bundle_path, "rb")
  on.exit(close(in_con), add = TRUE)
  magic <- readBin(in_con, what = "raw", n = 8L)
  if (!identical(magic, TARSHARE_BUNDLE_MAGIC)) {
    tarshare_storage_error("Corrupt tarshare file bundle: bad magic header.")
  }
  mlen <- readBin(in_con, what = "integer", n = 1L, size = 4L, endian = "little")
  if (length(mlen) != 1L || is.na(mlen) || mlen <= 0L || mlen > 67108864L) {
    tarshare_storage_error("Corrupt tarshare file bundle: invalid manifest length.")
  }
  mraw <- readBin(in_con, what = "raw", n = mlen)
  manifest <- jsonlite::fromJSON(rawToChar(mraw), simplifyVector = FALSE)
  files <- manifest$files
  if (!is.list(files) || length(files) == 0L) {
    tarshare_storage_error("Corrupt tarshare file bundle: empty file manifest.")
  }

  tarshare_mkdir(file.path(mirror, prefix))
  stage_dir <- file.path(mirror, prefix, paste0(".stage-", artifact_id, "-", Sys.getpid(), "-", tarshare_rand_hex(4L)))
  tarshare_mkdir(stage_dir)
  ok <- FALSE
  on.exit({
    if (!ok) unlink(stage_dir, recursive = TRUE)
  }, add = TRUE)

  rels <- character(length(files))
  for (i in seq_along(files)) {
    f <- files[[i]]
    rel <- tarshare_safe_relpath(f$rel)
    rels[[i]] <- rel
    target <- file.path(stage_dir, rel)
    tarshare_mkdir(dirname(target))
    remaining <- as.numeric(f$size)
    out_con <- file(target, "wb")
    tryCatch({
      while (remaining > 0) {
        take <- as.integer(min(remaining, TARSHARE_CHUNK_BYTES))
        buf <- readBin(in_con, what = "raw", n = take)
        if (length(buf) != take) {
          tarshare_storage_error(paste("Truncated file inside bundle:", rel))
        }
        writeBin(buf, out_con)
        remaining <- remaining - length(buf)
      }
    }, finally = close(out_con))
    got_sha <- tarshare_vfs_sha256_file(target)
    if (!identical(got_sha, f$sha256)) {
      tarshare_storage_error(paste("SHA-256 mismatch unpacking bundle member:", rel))
    }
    if (!is.null(f$mode) && .Platform$OS.type == "unix") {
      try(Sys.chmod(target, mode = sprintf("%o", as.integer(f$mode))), silent = TRUE)
    }
  }
  writeLines(rels, file.path(stage_dir, ".tarshare-ready"))
  tarshare_mirror_touch(stage_dir)

  # Atomic publish into mirror (race-safe if another process unpacked concurrently)
  if (!file.exists(ready_file)) {
    if (!file.rename(stage_dir, dest_dir)) {
      if (!file.exists(ready_file)) {
        tarshare_storage_error(paste("Failed to materialize mirror directory:", dest_dir))
      }
      unlink(stage_dir, recursive = TRUE)
    }
  } else {
    unlink(stage_dir, recursive = TRUE)
  }
  ok <- TRUE
  tarshare_mirror_touch(dest_dir)
  normalizePath(file.path(dest_dir, rels), winslash = "/", mustWork = FALSE)
}
