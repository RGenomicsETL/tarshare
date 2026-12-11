# The control lock serializes local start/stop requests. The daemon holds a
# separate lifetime lock, which the OS releases even after a process crash.
tarshare_local_start <- function(path, timeout, inline_max_bytes) {
  deadline <- proc.time()[["elapsed"]] + timeout
  control <- filelock::lock(file.path(path, ".tarshare-control.lock"),
                            timeout = tarshare_timeout_ms(timeout))
  if (is.null(control)) tarshare_storage_error("Timed out waiting for local coordinator startup or shutdown.")
  on.exit(filelock::unlock(control), add = TRUE)
  ready <- file.path(path, ".tarshare-server.json")
  startup <- file.path(path, ".tarshare-start")
  lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 0)
  process <- NULL
  log <- file.path(path, ".tarshare-server.log")
  if (!is.null(lifetime)) {
    tryCatch({
      unlink(c(ready, file.path(path, ".tarshare-stop")))
      start_token <- tarshare_rand_hex(16L)
      writeLines(start_token, startup)
    }, finally = filelock::unlock(lifetime))
    process <- callr::r_bg(
      tarshare_local_run,
      args = list(path = path, inline_max_bytes = inline_max_bytes, start_token = start_token),
      package = TRUE, libpath = .libPaths(), stdout = log, stderr = "2>&1",
      supervise = FALSE, cleanup = FALSE, cleanup_tree = FALSE
    )
  }
  repeat {
    if (file.exists(ready)) {
      endpoint <- jsonlite::fromJSON(ready)
      if (!identical(endpoint$host, Sys.info()[["nodename"]])) {
        tarshare_storage_error("This directory has a coordinator on another host; connect to a served URL instead.")
      }
      return(endpoint)
    }
    if (proc.time()[["elapsed"]] >= deadline) break
    if (!is.null(process) && !process$is_alive()) {
      lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 0)
      if (!is.null(lifetime)) {
        filelock::unlock(lifetime)
        break
      }
    }
    Sys.sleep(0.05)
  }
  detail <- if (file.exists(log)) paste(utils::tail(readLines(log, warn = FALSE), 10L), collapse = "\n") else ""
  tarshare_storage_error(paste0("Local coordinator did not become ready. See ", log, "\n", detail))
}

tarshare_local_run <- function(path, inline_max_bytes, start_token) {
  lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 0)
  if (is.null(lifetime)) return(invisible(NULL))
  on.exit(filelock::unlock(lifetime), add = TRUE)
  startup <- file.path(path, ".tarshare-start")
  if (!file.exists(startup) || !identical(readLines(startup, warn = FALSE), start_token)) {
    return(invisible(NULL))
  }
  ready <- file.path(path, ".tarshare-server.json")
  stop_file <- file.path(path, ".tarshare-stop")
  server <- NULL
  on.exit({
    if (!is.null(server)) {
      try(tarshare_stop(server), silent = TRUE)
      try(DBI::dbDisconnect(server$con, shutdown = TRUE), silent = TRUE)
    }
    unlink(c(ready, stop_file, startup))
  }, add = TRUE, after = FALSE)
  unlink(c(ready, stop_file))
  url <- if (.Platform$OS.type == "windows") {
    paste0("ipc://tarshare-", start_token)
  } else {
    paste0("ipc://", file.path(tempdir(), "tarshare.sock"))
  }
  server <- tarshare_serve(path = path, url = url, inline_max_bytes = inline_max_bytes)
  endpoint <- list(url = server$url, instance_token = server$instance_token,
                   pid = Sys.getpid(), host = Sys.info()[["nodename"]])
  tmp <- tempfile(".tarshare-ready-", tmpdir = path)
  on.exit(unlink(tmp), add = TRUE)
  jsonlite::write_json(endpoint, tmp, auto_unbox = TRUE)
  if (!file.rename(tmp, ready)) tarshare_storage_error("Could not publish the local coordinator endpoint.")
  unlink(startup)
  while (dir.exists(path)) {
    if (file.exists(stop_file) &&
        identical(readLines(stop_file, warn = FALSE), server$instance_token)) break
    Sys.sleep(0.05)
  }
  invisible(NULL)
}

tarshare_local_stop <- function(path, timeout) {
  if (!dir.exists(path)) return(invisible(NULL))
  path <- normalizePath(path, winslash = "/")
  deadline <- proc.time()[["elapsed"]] + timeout
  control <- filelock::lock(file.path(path, ".tarshare-control.lock"),
                            timeout = tarshare_timeout_ms(timeout))
  if (is.null(control)) tarshare_storage_error("Timed out waiting to stop the local coordinator.")
  on.exit(filelock::unlock(control), add = TRUE)
  ready <- file.path(path, ".tarshare-server.json")
  stop_file <- file.path(path, ".tarshare-stop")
  requested <- FALSE
  repeat {
    lifetime <- filelock::lock(file.path(path, ".tarshare-server.lock"), timeout = 0)
    if (!is.null(lifetime)) {
      unlink(c(ready, stop_file, file.path(path, ".tarshare-start")))
      filelock::unlock(lifetime)
      return(invisible(NULL))
    }
    if (!requested && file.exists(ready)) {
      endpoint <- jsonlite::fromJSON(ready)
      if (!identical(endpoint$host, Sys.info()[["nodename"]])) {
        tarshare_storage_error("Stop the directory coordinator on its own host.")
      }
      writeLines(endpoint$instance_token, stop_file)
      requested <- TRUE
    }
    if (proc.time()[["elapsed"]] >= deadline) {
      tarshare_storage_error("Timed out stopping the local coordinator; it was not force-killed.")
    }
    Sys.sleep(0.05)
  }
}
