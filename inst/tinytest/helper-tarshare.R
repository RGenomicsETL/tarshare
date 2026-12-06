# Shared fixtures, sourced by the test files. A "path" store runs its server in this process over
# inproc://; a "served" store is a tarshare_serve() listener on loopback TCP,
# also in this process, which child processes reach through its URL.

library(tarshare)

store_modes <- c("path", "served")

store_fixture <- function(mode = "served", ...) {
  root <- tempfile("tarshare-test-")
  dir.create(root)
  fixture <- list(root = root, mode = mode)
  if (identical(mode, "path")) {
    fixture$store <- tarshare_connect(path = file.path(root, "store"), ...)
  } else {
    fixture$server <- tarshare_serve(file.path(root, "store"), ...)
    fixture$store <- tarshare_connect(url = fixture$server$url,
                                      mirror = file.path(root, "mirror"))
  }
  fixture
}

store_cleanup <- function(fixture) {
  tarshare_disconnect(fixture$store)
  if (!is.null(fixture$server)) tarshare_stop(fixture$server)
  unlink(fixture$root, recursive = TRUE)
}

# Run `test(fixture)` once per store mode.
for_each_store <- function(test, modes = store_modes) {
  for (mode in modes) {
    fixture <- store_fixture(mode)
    tryCatch(test(fixture), finally = store_cleanup(fixture))
  }
}

# A second client of a served store with its own mirror, as on another host.
client_of <- function(fixture, name) {
  tarshare_connect(url = fixture$server$url, mirror = file.path(fixture$root, name))
}

events_of <- function(code) {
  events <- character()
  value <- withCallingHandlers(code, tarshare_event = function(event) {
    events <<- c(events, event$event)
    invokeRestart("muffleMessage")
  })
  list(value = value, events = events)
}

# Start an R child process with this library path and the store URL.
child_process <- function(fixture, code, ...) {
  callr::r_bg(code, list(url = fixture$server$url, ...),
              libpath = .libPaths(), package = FALSE, supervise = TRUE)
}

wait_for <- function(condition, timeout = 30) {
  start <- Sys.time()
  while (!condition()) {
    if (as.numeric(Sys.time() - start, units = "secs") > timeout) {
      stop("Timed out waiting for a test condition.")
    }
    Sys.sleep(0.02)
  }
  invisible(TRUE)
}

count_lines <- function(path) if (file.exists(path)) length(readLines(path)) else 0L
