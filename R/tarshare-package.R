#' @keywords internal
#' @importFrom duckdb duckdb
"_PACKAGE"

# Package-private runtime state: active run context stack and session default store.
.tarshare_state <- new.env(parent = emptyenv())
.tarshare_state$default_store <- NULL
.tarshare_state$run_stack <- list()
.tarshare_state$obj_counter <- 0L
.tarshare_state$local_con <- NULL

tarshare_obj_blob_key <- function(artifact_id) {
  tarshare_valid_sha256(artifact_id)
  paste0("blobs/", substr(artifact_id, 1L, 2L), "/", artifact_id)
}

tarshare_next_obj_name <- function(prefix = "ts_obj") {
  .tarshare_state$obj_counter <- .tarshare_state$obj_counter + 1L
  sprintf("%s_%d_%d", prefix, Sys.getpid(), .tarshare_state$obj_counter)
}

tarshare_active_run <- function() {
  stk <- .tarshare_state$run_stack
  if (length(stk) == 0L) NULL else stk[[length(stk)]]
}

tarshare_push_run <- function(ctx) {
  .tarshare_state$run_stack <- c(.tarshare_state$run_stack, list(ctx))
  invisible(ctx)
}

tarshare_pop_run <- function() {
  n <- length(.tarshare_state$run_stack)
  if (n > 0L) {
    .tarshare_state$run_stack <- .tarshare_state$run_stack[-n]
  }
  invisible(NULL)
}

# Shared local Rducknng connection for client-side VFS/Obj operations (lazy init).
tarshare_local_con <- function() {
  con <- .tarshare_state$local_con
  if (!is.null(con) && DBI::dbIsValid(con)) return(con)
  con <- Rducknng::rducknng_connect()
  .tarshare_state$local_con <- con
  con
}

.onUnload <- function(libpath) {
  con <- .tarshare_state$local_con
  .tarshare_state$local_con <- NULL
  if (!is.null(con) && DBI::dbIsValid(con)) {
    try(DBI::dbDisconnect(con, shutdown = TRUE), silent = TRUE)
  }
}
