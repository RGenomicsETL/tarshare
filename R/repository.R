#' Use a store as a targets content repository
#'
#' Returns a [targets::tar_repository_cas()] repository which keeps the data
#' of ordinary targets in a tarshare store. Each object is pinned by the
#' `targets` store that uploaded or downloaded it.
#'
#' @param store A [tarshare_connect()] description.
#' @param consistent Passed to [targets::tar_repository_cas()].
#' @return A `targets` repository object for `tar_option_set(repository = )`.
#' @export
tarshare_repository <- function(store, consistent = FALSE) {
  tarshare_store_check(store)
  tarshare_flag(consistent, "consistent")
  if (!requireNamespace("targets", quietly = TRUE)) {
    stop("tarshare_repository() requires the targets package.", call. = FALSE)
  }
  targets::tar_repository_cas(
    upload = function(key, path) tarshare::tarshare_cas_upload(key, path, store),
    download = function(key, path) tarshare::tarshare_cas_download(key, path, store),
    exists = function(key) tarshare::tarshare_cas_exists(key, store),
    list = function(keys) tarshare::tarshare_cas_list(keys, store),
    consistent = consistent, substitute = list(store = store)
  )
}

#' Content repository callbacks
#'
#' Called by the repository from [tarshare_repository()]; not for direct use.
#'
#' @param key `targets` content key.
#' @param path File to upload, or download destination.
#' @param store A [tarshare_connect()] description.
#' @param keys Keys to check.
#' @return `tarshare_cas_exists()` and `tarshare_cas_list()` return what
#'   [targets::tar_repository_cas()] expects; the others `NULL`, invisibly.
#' @name tarshare_cas
#' @keywords internal
#' @export
tarshare_cas_upload <- function(key, path, store) {
  owner <- tarshare_owner(targets::tar_path_store())
  tarshare_run_key(store, tarshare_native_key(key), "native", owner, FALSE, function(stage) {
    tarshare_copy_path(path, file.path(stage, "files", "payload"))
    file.path(stage, "files", "payload")
  })
  invisible(NULL)
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_download <- function(key, path, store) {
  found <- tarshare_rpc(store, "lookup", list(key = tarshare_native_key(key),
                                              owner = tarshare_owner(targets::tar_path_store())))
  if (is.null(found)) tarshare_storage_error(paste("Missing content key", key))
  if (file.exists(path)) stop("CAS download destination already exists.", call. = FALSE)
  fetched <- tarshare_fetch(store, found$object)
  tarshare_copy_path(file.path(fetched$path, "files", "payload"), path)
  invisible(NULL)
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_exists <- function(key, store) {
  !is.null(tarshare_rpc(store, "lookup", list(key = tarshare_native_key(key),
                                              owner = tarshare_owner(targets::tar_path_store()))))
}

#' @rdname tarshare_cas
#' @export
tarshare_cas_list <- function(keys, store) {
  keys[vapply(keys, tarshare_cas_exists, logical(1), store = store)]
}

tarshare_native_key <- function(key) {
  tarshare_string(key, "key")
  digest::digest(paste0("targets:", key), algo = "sha256", serialize = FALSE)
}
