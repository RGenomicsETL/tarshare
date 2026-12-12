library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({
  tmp <- ts_tempdir("ts-fencing-")
  on.exit(unlink(tmp, recursive = TRUE), add = TRUE)
  path <- file.path(tmp, "store")
  srv <- tarshare_serve(path = path, collect_every = Inf)
  st <- tarshare_connect(srv, mirror = file.path(tmp, "mirror"))
  close_server <- function() {
    tarshare_disconnect(st)
    tarshare_stop(srv)
    if (DBI::dbIsValid(srv$con)) DBI::dbDisconnect(srv$con, shutdown = TRUE)
  }
  on.exit(close_server(), add = TRUE, after = FALSE)
  claim <- function(key) {
    tarshare:::tarshare_store_call(st, "claim", list(key = key, format = "rds", owner = NULL, parent_key = NULL))
  }
  bytes <- serialize(42L, NULL, version = 3L)
  publish <- function(key, epoch) {
    tarshare:::tarshare_store_call(st, "publish", list(
      key = key, epoch = epoch, format = "rds", artifact_id = NULL,
      result_inline = tarshare:::tarshare_base64_encode(bytes), size_bytes = length(bytes), owner = NULL
    ))
  }

  first <- claim("gc-key")
  expect_true(publish("gc-key", first$epoch)$won)
  published_epoch <- tarshare_runs(st)$epoch[[1L]]
  tarshare_collect(st, max_bytes = 0)
  expect_identical(nrow(tarshare_runs(st)), 0L)

  other <- claim("other-key")
  second <- claim("gc-key")
  expect_true(other$epoch > published_epoch)
  expect_true(second$epoch > other$epoch)
  expect_true(inherits(tryCatch(publish("gc-key", first$epoch), tarshare_epoch_lost = identity), "tarshare_epoch_lost"))
  expect_equal(DBI::dbGetQuery(srv$con, "SELECT epoch FROM leases WHERE key = 'gc-key'")$epoch[[1L]], second$epoch)
  expect_true(publish("gc-key", second$epoch)$won)
  expect_true(publish("other-key", other$epoch)$won)
  before_restart <- max(tarshare_runs(st)$epoch)
  tarshare_collect(st, max_bytes = 0)
  expect_identical(nrow(tarshare_runs(st)), 0L)

  close_server()
  srv <- tarshare_serve(path = path, collect_every = Inf)
  st <- tarshare_connect(srv, mirror = file.path(tmp, "mirror"))
  third <- claim("gc-key")
  expect_true(third$epoch > before_restart)
  expect_true(inherits(tryCatch(publish("gc-key", first$epoch), tarshare_epoch_lost = identity), "tarshare_epoch_lost"))
  expect_true(publish("gc-key", third$epoch)$won)

  # Initialize a missing sequence above the epochs stored in run rows.
  close_server()
  con <- DBI::dbConnect(duckdb::duckdb(), file.path(path, "tarshare.duckdb"))
  DBI::dbExecute(con, "DROP SEQUENCE fencing_epochs")
  DBI::dbExecute(con, "UPDATE runs SET epoch = 1000000")
  DBI::dbDisconnect(con, shutdown = TRUE)
  srv <- tarshare_serve(path = path, collect_every = Inf)
  st <- tarshare_connect(srv, mirror = file.path(tmp, "mirror"))
  bootstrapped <- claim("bootstrap-key")
  expect_true(bootstrapped$epoch > 1000000)
  expect_true(publish("bootstrap-key", bootstrapped$epoch)$won)

  # Fenced requests preserve large tokens through JSON serialization.
  close_server()
  con <- DBI::dbConnect(duckdb::duckdb(), file.path(path, "tarshare.duckdb"))
  DBI::dbExecute(con, "DROP SEQUENCE fencing_epochs")
  DBI::dbExecute(con, "CREATE SEQUENCE fencing_epochs START 1000000000000008 MAXVALUE 9007199254740991 NO CYCLE")
  DBI::dbDisconnect(con, shutdown = TRUE)
  srv <- tarshare_serve(path = path, collect_every = Inf)
  st <- tarshare_connect(srv, mirror = file.path(tmp, "mirror"))
  large <- claim("large-key")
  expect_equal(large$epoch, 1000000000000008)
  expect_true(publish("large-key", large$epoch)$won)
  tarshare_collect(st, max_bytes = 0)
  reclaimed <- claim("large-key")
  expect_equal(reclaimed$epoch, 1000000000000010)
  expect_true(inherits(tryCatch(publish("large-key", large$epoch), tarshare_epoch_lost = identity), "tarshare_epoch_lost"))
  expect_equal(DBI::dbGetQuery(srv$con, "SELECT epoch FROM leases WHERE key = 'large-key'")$epoch[[1L]], reclaimed$epoch)
  expect_true(publish("large-key", reclaimed$epoch)$won)

  # The final exactly representable token is valid; exhaustion rolls back the next claim.
  close_server()
  con <- DBI::dbConnect(duckdb::duckdb(), file.path(path, "tarshare.duckdb"))
  DBI::dbExecute(con, "DROP SEQUENCE fencing_epochs")
  DBI::dbExecute(con, "CREATE SEQUENCE fencing_epochs START 9007199254740991 MAXVALUE 9007199254740991 NO CYCLE")
  DBI::dbDisconnect(con, shutdown = TRUE)
  srv <- tarshare_serve(path = path, collect_every = Inf)
  st <- tarshare_connect(srv, mirror = file.path(tmp, "mirror"))
  last <- claim("limit-key")
  expect_equal(last$epoch, 9007199254740991)
  expect_error(claim("overflow-key"), "reached maximum value")
  expect_identical(nrow(DBI::dbGetQuery(srv$con, "SELECT key FROM runs WHERE key = 'overflow-key'")), 0L)
  expect_equal(DBI::dbGetQuery(srv$con, "SELECT epoch FROM leases WHERE key = 'limit-key'")$epoch[[1L]], last$epoch)
  DBI::dbExecute(srv$con, "DELETE FROM leases")
})
