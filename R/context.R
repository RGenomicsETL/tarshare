#' Declare execution context for shared run keys
#'
#' Describes the runtime environment properties that become part of a shared
#' computation key. Use `profile = "portable"` (the default) to share results
#' across machines with the same R minor version and package versions regardless
#' of OS/CPU patch differences, or `profile = "strict"` to bind the exact OS,
#' architecture, and full R version string.
#'
#' @param packages Character vector of package names whose installed versions
#'   should be included in the context.
#' @param extra Optional named list of extra context values (e.g. model weights
#'   version, genome build, container digest).
#' @param profile Either `"portable"` (default) or `"strict"`.
#' @return A `tarshare_context` object.
#' @export
tarshare_context <- function(packages = character(), extra = list(),
                             profile = c("portable", "strict")) {
  profile <- match.arg(profile)
  if (!is.character(packages) || anyNA(packages)) {
    stop("packages must be a character vector without NA.", call. = FALSE)
  }
  if (!is.list(extra)) {
    stop("extra must be a list.", call. = FALSE)
  }
  pkgs <- sort(unique(packages[nzchar(packages)]))
  pkg_versions <- stats::setNames(
    vapply(pkgs, function(p) {
      if (!requireNamespace(p, quietly = TRUE)) {
        tarshare_identity_error(paste0("Declared context package is not installed: ", p))
      }
      as.character(utils::packageVersion(p))
    }, character(1L)),
    pkgs
  )
  r_ver <- if (profile == "portable") {
    paste0(R.version$major, ".", strsplit(R.version$minor, ".", fixed = TRUE)[[1L]][[1L]])
  } else {
    R.version.string
  }
  platform <- if (profile == "portable") {
    list(endian = .Platform$endian, ptr_size = .Machine$sizeof.pointer)
  } else {
    si <- Sys.info()
    list(
      sysname = unname(si[["sysname"]]),
      machine = unname(si[["machine"]]),
      endian = .Platform$endian,
      ptr_size = .Machine$sizeof.pointer
    )
  }
  structure(
    list(
      profile = profile,
      r_version = r_ver,
      platform = platform,
      packages = pkg_versions,
      extra = tarshare_sanitize_value(extra, for_fingerprint = TRUE)
    ),
    class = "tarshare_context"
  )
}

#' Identify input files by content rather than path
#'
#' Hashes one or more files or directories using streaming SHA-256 and returns
#' an immutable `tarshare_file` character vector. When passed into
#' [tarshare_run()] or [tar_shared()], the computation key depends on the file
#' contents and optional role names, never on absolute filesystem paths.
#'
#' @param paths Character vector of existing file or directory paths. Optional
#'   names act as semantic roles in the computation key.
#' @return A `tarshare_file` vector.
#' @export
tarshare_file <- function(paths) {
  if (!is.character(paths) || anyNA(paths) || !all(nzchar(paths))) {
    stop("paths must be a character vector of nonempty paths without NA.", call. = FALSE)
  }
  ids <- vapply(paths, function(p) {
    if (!file.exists(p)) {
      tarshare_storage_error(paste("Input file does not exist:", p))
    }
    rl_top <- Sys.readlink(p)
    if (!is.na(rl_top) && nzchar(rl_top)) {
      tarshare_storage_error(paste("Symlinks are not permitted in tarshare_file():", p))
    }
    if (dir.exists(p)) {
      root <- normalizePath(p, winslash = "/", mustWork = TRUE)
      subs <- sort(list.files(root, recursive = TRUE, all.files = TRUE, no.. = TRUE))
      full_subs <- file.path(root, subs)
      rls <- Sys.readlink(full_subs)
      if (any(!is.na(rls) & nzchar(rls))) {
        tarshare_storage_error(paste("Symlinks are not permitted inside tarshare_file() directory:", p))
      }
      members <- subs[!dir.exists(full_subs)]
      hashes <- vapply(file.path(root, members), tarshare_vfs_sha256_file, character(1L))
      digest::digest(list(dir = TRUE, members = members, hashes = unname(hashes)), algo = "sha256")
    } else {
      tarshare_vfs_sha256_file(normalizePath(p, winslash = "/", mustWork = TRUE))
    }
  }, character(1L), USE.NAMES = FALSE)
  out <- tarshare_file_new(paths, ids)
  if (!is.null(names(paths))) names(out) <- names(paths)
  out
}
