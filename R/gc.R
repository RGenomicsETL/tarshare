#' Create a retention owner identifier
#'
#' Retention pins belong to an owner string (for example a pipeline name or CI
#' branch). Multiple clients may share the same owner; connection-scoped read
#' holds protect active downloads independently of owner release.
#'
#' @param id Optional nonempty string; defaults to a unique owner id.
#' @return A single character string.
#' @export
tarshare_owner <- function(id = NULL) {
  if (is.null(id)) return(paste0("owner-", tarshare_rand_hex(8L)))
  tarshare_string(id, "id")
  id
}

#' Manage retention pins and synchronize them with a targets pipeline
#'
#' - `tarshare_retain()` pins `keys` for `owner`.
#' - `tarshare_release()` drops pins for `owner` (all pins when `keys = NULL`).
#' - `tarshare_sync_pins()` atomically replaces `owner`'s pin set with `keys`,
#'   unpinning keys superseded by newer pipeline runs.
#' - `tarshare_sync_targets()` reads the live metadata of a `targets` store and
#'   pins only the tarshare keys still referenced by current targets.
#'
#' @param store A `tarshare_store` handle (or `NULL` for default store).
#' @param keys Character vector of run keys.
#' @param owner Retention owner string (defaults to `store$owner`).
#' @param targets_store Path to the `_targets` directory for `tarshare_sync_targets()`.
#' @return Result list from the store, invisibly.
#' @export
tarshare_retain <- function(store, keys, owner = NULL) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  eff_owner <- owner %||% st$owner
  tarshare_string(eff_owner, "owner")
  if (!is.character(keys) || anyNA(keys)) stop("keys must be a character vector without NA.", call. = FALSE)
  keys <- unique(keys[nzchar(keys)])
  if (length(keys) == 0L) return(invisible(list(ok = TRUE)))
  invisible(tarshare_store_call(st, "retain", list(owner = eff_owner, keys = as.list(keys))))
}

#' @rdname tarshare_retain
#' @export
tarshare_release <- function(store, owner = NULL, keys = NULL) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  eff_owner <- owner %||% st$owner
  tarshare_string(eff_owner, "owner")
  if (!is.null(keys)) {
    if (!is.character(keys) || anyNA(keys)) stop("keys must be NULL or a character vector without NA.", call. = FALSE)
    keys <- as.list(unique(keys[nzchar(keys)]))
  }
  invisible(tarshare_store_call(st, "release", list(owner = eff_owner, keys = keys)))
}

#' @rdname tarshare_retain
#' @export
tarshare_sync_pins <- function(store, keys, owner = NULL) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  eff_owner <- owner %||% st$owner
  tarshare_string(eff_owner, "owner")
  if (!is.character(keys) || anyNA(keys)) stop("keys must be a character vector without NA.", call. = FALSE)
  keys <- unique(keys[nzchar(keys)])
  invisible(tarshare_store_call(st, "sync_pins", list(owner = eff_owner, keys = as.list(keys))))
}

#' @rdname tarshare_retain
#' @export
tarshare_sync_targets <- function(store = NULL, targets_store = "_targets", owner = NULL) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  eff_owner <- owner %||% st$owner
  tarshare_string(eff_owner, "owner")
  meta_file <- file.path(targets_store, "meta", "meta")
  if (!file.exists(meta_file)) {
    tarshare_storage_error(paste("targets metadata file does not exist:", meta_file))
  }
  meta <- targets::tar_meta(store = targets_store)
  keys <- character()
  if (is.data.frame(meta) && "name" %in% names(meta)) {
    live_targets <- meta$name
    pin_dir <- file.path(targets_store, "tarshare_pins")
    if (dir.exists(pin_dir)) {
      pfiles <- list.files(pin_dir, pattern = "\\.pin$", full.names = TRUE)
      for (pf in pfiles) {
        ln <- tryCatch(readLines(pf, n = 2L, warn = FALSE), error = function(e) character())
        if (length(ln) == 2L && ln[[1L]] %in% live_targets && nzchar(ln[[2L]])) {
          keys <- c(keys, ln[[2L]])
        }
      }
    }
    pin_log <- file.path(targets_store, "tarshare_pins.txt")
    if (file.exists(pin_log)) {
      lines <- readLines(pin_log, warn = FALSE)
      parts <- strsplit(lines, "\t", fixed = TRUE)
      for (p in parts) {
        if (length(p) == 2L && p[[1L]] %in% live_targets && nzchar(p[[2L]])) {
          keys <- c(keys, p[[2L]])
        }
      }
    }
  }
  tarshare_sync_pins(st, unique(keys), owner = eff_owner)
}

#' Collect unpinned runs and reclaim unreferenced CAS blobs
#'
#' Runs two-phase non-quiescent garbage collection across both the control plane
#' and the underlying object store (`ducknng_obj_delete()`):
#' 1. **Index eviction:** Pinned published runs are always kept. Unpinned
#'    published runs are retained up to `max_bytes` (LRU by `last_access_ms`)
#'    and `max_age` seconds; set `max_bytes = 0` or `max_age = 0` to evict all
#'    unpinned runs immediately. Abandoned open/cancelled/failed runs without a
#'    live lease older than `run_ttl` seconds are reaped.
#' 2. **Physical sweep:** Deletes every CAS blob not referenced by a surviving
#'    run, open step event, signal, active `read_hold`, or active `upload_hold`.
#'
#' @param store A `tarshare_store` handle (or `NULL` for default store).
#' @param max_bytes Maximum total bytes of *unpinned* published runs to keep as
#'   an LRU warm cache (default `0`, evicting all unpinned runs).
#' @param max_age Maximum idle age in seconds for unpinned published runs
#'   (default `Inf`).
#' @param run_ttl Maximum age in seconds for unleased non-published runs before
#'   reaping (default `86400`).
#' @param grace Minimum age in seconds before sweeping unreferenced blobs on
#'   serverless object stores, protecting concurrent in-flight uploads
#'   (default `0`).
#' @param dry_run If `TRUE`, report what would be collected without deleting.
#' @return A named list summarizing `evicted_runs`, `reaped_open_runs`,
#'   `deleted_artifacts`, `freed_bytes`, `retained_runs`, `retained_bytes`, and
#'   `dry_run`.
#' @export
tarshare_collect <- function(store = NULL,
                             max_bytes = 0,
                             max_age = Inf,
                             run_ttl = 86400,
                             grace = 0,
                             dry_run = FALSE) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  max_bytes <- tarshare_bytes_limit(max_bytes, "max_bytes")
  tarshare_seconds(max_age, "max_age", allow_inf = TRUE)
  tarshare_seconds(run_ttl, "run_ttl", allow_inf = TRUE)
  tarshare_seconds(grace, "grace", allow_inf = FALSE)
  tarshare_flag(dry_run, "dry_run")

  tarshare_store_call(st, "collect", list(
    max_bytes = if (is.finite(max_bytes)) as.numeric(max_bytes) else NULL,
    max_age_ms = if (is.finite(max_age)) as.numeric(max_age * 1000) else NULL,
    run_ttl_ms = if (is.finite(run_ttl)) as.numeric(run_ttl * 1000) else NULL,
    grace_ms = as.numeric(grace * 1000),
    dry_run = dry_run
  ))
}

#' Prune a client mirror directory down to an LRU byte budget
#'
#' Scans materialized artifact directories under `store$mirror` and removes the
#' least-recently-used entries (by `.tarshare-atime`) until total mirror disk
#' usage is at most `max_bytes`.
#'
#' @param store A `tarshare_store` handle (or `NULL` for default store).
#' @param max_bytes Target maximum mirror size in bytes (defaults to
#'   `store$mirror_max_bytes`).
#' @param dry_run If `TRUE`, calculate evictions without removing files.
#' @return Named list with `removed_entries`, `freed_bytes`, `retained_bytes`,
#'   and `dry_run`.
#' @export
tarshare_mirror_prune <- function(store = NULL, max_bytes = NULL, dry_run = FALSE) {
  own_store <- !inherits(store, "tarshare_store") && !is.null(store)
  st <- tarshare_resolve_store(store)
  if (own_store) on.exit(tarshare_disconnect(st), add = TRUE)
  limit <- if (is.null(max_bytes)) st$mirror_max_bytes else max_bytes
  limit <- tarshare_bytes_limit(limit, "max_bytes")
  tarshare_flag(dry_run, "dry_run")

  mirror <- st$mirror
  if (!dir.exists(mirror)) {
    return(list(removed_entries = 0L, freed_bytes = 0, retained_bytes = 0, dry_run = dry_run))
  }

  # Entries live at <mirror>/<2-hex-prefix>/<64-hex-artifact-id>
  prefixes <- list.dirs(mirror, full.names = TRUE, recursive = FALSE)
  entries <- list()
  for (pdir in prefixes) {
    if (startsWith(basename(pdir), ".")) next
    subs <- list.dirs(pdir, full.names = TRUE, recursive = FALSE)
    for (ed in subs) {
      if (startsWith(basename(ed), ".")) next
      files <- list.files(ed, all.files = TRUE, full.names = TRUE, recursive = TRUE, no.. = TRUE)
      sz <- sum(file.info(files)$size, na.rm = TRUE)
      at_file <- file.path(ed, ".tarshare-atime")
      atime <- if (file.exists(at_file)) {
        suppressWarnings(as.numeric(readLines(at_file, n = 1L, warn = FALSE)))
      } else {
        as.numeric(file.info(ed)$mtime) * 1000
      }
      if (is.na(atime)) atime <- 0
      entries[[length(entries) + 1L]] <- list(dir = ed, size = as.numeric(sz), atime = atime)
    }
  }

  if (length(entries) == 0L) {
    return(list(removed_entries = 0L, freed_bytes = 0, retained_bytes = 0, dry_run = dry_run))
  }

  ord <- order(vapply(entries, `[[`, numeric(1L), "atime"), decreasing = TRUE)
  entries <- entries[ord]
  total <- sum(vapply(entries, `[[`, numeric(1L), "size"))
  if (!is.finite(limit) || total <= limit) {
    return(list(removed_entries = 0L, freed_bytes = 0, retained_bytes = total, dry_run = dry_run))
  }

  cum <- 0
  removed <- 0L
  freed <- 0
  retained <- 0
  for (item in entries) {
    if (cum + item$size <= limit) {
      cum <- cum + item$size
      retained <- retained + item$size
    } else {
      removed <- removed + 1L
      freed <- freed + item$size
      if (!dry_run) unlink(item$dir, recursive = TRUE)
    }
  }
  list(removed_entries = removed, freed_bytes = freed, retained_bytes = retained, dry_run = dry_run)
}
