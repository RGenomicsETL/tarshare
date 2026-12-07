#' Identify a retention owner
#'
#' @param store A targets store path, or `NULL` to select the running pipeline.
#' @return A stable owner string. Outside targets, defaults to the working
#'   directory.
#' @export
tarshare_owner <- function(store = NULL) {
  if (is.null(store) && targets::tar_active()) {
    store <- targets::tar_path_store()
  }
  if (!is.null(store)) {
    store <- path.expand(store)
    if (!grepl("^(/|[A-Za-z]:[/\\\\]|\\\\\\\\)", store)) store <- file.path(getwd(), store)
    return(paste0("targets:", normalizePath(store, winslash = "/", mustWork = FALSE)))
  }
  paste0("R:", normalizePath(getwd(), winslash = "/", mustWork = TRUE))
}

#' Retain, release and collect results
#'
#' Every published result is pinned by the owners that used it: by default a
#' `targets` store, or the working directory outside a pipeline. A result
#' with no pins, and every content object no result, step or queued call
#' refers to, is deleted by collection. The server collects on a timer; see
#' `collect_every` in [tarshare_serve()]. `tarshare_collect()` collects now.
#'
#' @param store A [tarshare_connect()] description.
#' @param keys Result or call keys.
#' @param owner Owner string; see [tarshare_owner()].
#' @return `tarshare_references()` returns a data frame with columns `owner`,
#'   `key`, `object` and `format`. `tarshare_retain()` returns the number of
#'   keys the owner pins. The others return `NULL`, invisibly.
#' @name tarshare_retention
#' @export
tarshare_references <- function(store) {
  tarshare_store_check(store)
  refs <- tarshare_rpc(store, "references")
  if (length(refs) == 0L) {
    return(data.frame(owner = character(), key = character(), object = character(),
                      format = character()))
  }
  refs <- as.data.frame(refs, stringsAsFactors = FALSE)
  for (column in c("object", "format")) {
    refs[[column]] <- if (is.null(refs[[column]])) {
      rep(NA_character_, nrow(refs))
    } else {
      as.character(refs[[column]])
    }
  }
  refs[c("owner", "key", "object", "format")]
}

#' @rdname tarshare_retention
#' @export
tarshare_retain <- function(store, keys, owner = tarshare_owner()) {
  tarshare_store_check(store)
  tarshare_string(owner, "owner")
  if (!is.character(keys) || anyNA(keys)) stop("keys must be a character vector.", call. = FALSE)
  tarshare_rpc(store, "retain", list(owner = owner, keys = I(keys)))
}

#' @rdname tarshare_retention
#' @export
tarshare_release <- function(store, owner = tarshare_owner(), keys = NULL) {
  tarshare_store_check(store)
  tarshare_string(owner, "owner")
  if (!is.null(keys) && (!is.character(keys) || anyNA(keys))) {
    stop("keys must be NULL or a character vector.", call. = FALSE)
  }
  tarshare_rpc(store, "release", list(owner = owner, keys = if (!is.null(keys)) I(keys)))
  invisible(NULL)
}

#' @rdname tarshare_retention
#' @export
tarshare_collect <- function(store) {
  tarshare_store_check(store)
  tarshare_rpc(store, "collect_index")
  tarshare_rpc(store, "collect_objects")
  tarshare_rpc(store, "collect_files")
  invisible(NULL)
}
