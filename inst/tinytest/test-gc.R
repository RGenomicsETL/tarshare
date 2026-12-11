library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({

tmp <- ts_tempdir("ts-gc-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

check_gc <- function(label, st, blob_dir) {
  o1 <- tarshare_owner(paste0("proj-", label))
  big1 <- rep(1.5, 45000) # > 256 KiB -> CAS blob
  big2 <- rep(2.5, 45000)
  big3 <- rep(3.5, 45000)

  k1 <- tarshare_key(big1 + 0, inputs = list(big1 = big1))
  k2 <- tarshare_key(big2 + 0, inputs = list(big2 = big2))
  k3 <- tarshare_key(big3 + 0, inputs = list(big3 = big3))

  ts_quiet_run(tarshare_run(big1 + 0, store = st, inputs = list(big1 = big1), owner = o1, key = k1))
  Sys.sleep(0.05)
  ts_quiet_run(tarshare_run(big2 + 0, store = st, inputs = list(big2 = big2), owner = o1, key = k2))
  Sys.sleep(0.05)
  ts_quiet_run(tarshare_run(big3 + 0, store = st, inputs = list(big3 = big3), owner = NULL, key = k3))

  # Sync pins so only k1 remains pinned; k2 & k3 become unpinned
  tarshare_sync_pins(st, c(k1), owner = o1)

  # LRU budget big enough for 1 unpinned blob (~400 KB) keeps most-recent k3, evicts older k2!
  gc_lru <- tarshare_collect(st, max_bytes = 450000, dry_run = FALSE)
  expect_identical(as.integer(gc_lru$evicted_runs), 1L, info = label)
  expect_identical(tarshare_status(k1, store = st)$state, "published", info = label)
  expect_identical(tarshare_status(k2, store = st)$state, "empty", info = label)
  expect_identical(tarshare_status(k3, store = st)$state, "published", info = label)

  # Dry-run with max_bytes = 0 reports k3 without deleting it
  gc_dry <- tarshare_collect(st, max_bytes = 0, dry_run = TRUE)
  expect_identical(as.integer(gc_dry$evicted_runs), 1L, info = label)
  expect_identical(tarshare_status(k3, store = st)$state, "published", info = label)

  # Real collect with max_bytes = 0 evicts k3 and physically deletes its blob from disk!
  blobs_before <- list.files(blob_dir, recursive = TRUE)
  gc_real <- tarshare_collect(st, max_bytes = 0, dry_run = FALSE)
  blobs_after <- list.files(blob_dir, recursive = TRUE)
  expect_identical(as.integer(gc_real$evicted_runs), 1L, info = label)
  expect_true(gc_real$deleted_artifacts >= 1L, info = label)
  expect_true(length(blobs_after) < length(blobs_before), info = label)
  expect_identical(tarshare_status(k1, store = st)$state, "published", info = label)
  expect_identical(tarshare_status(k3, store = st)$state, "empty", info = label)

  # Reap abandoned cancelled runs older than run_ttl = 0
  hc <- tarshare_dispatch("noop", list(id = 1), store = st, key = paste0("canc-", label))
  tarshare_cancel(hc)
  gc_reap <- tarshare_collect(st, max_bytes = Inf, run_ttl = 0)
  expect_true(gc_reap$reaped_open_runs >= 1L, info = label)

  # Client mirror LRU pruning
  f_src <- file.path(tmp, paste0("m_", label, ".bin"))
  writeBin(raw(4096), f_src)
  p1 <- ts_quiet_run(tarshare_run({
    p <- tempfile(fileext = ".bin"); file.copy(s, p); p
  }, store = st, inputs = list(s = tarshare_file(f_src), tag = "m1"), format = "file", owner = o1))
  Sys.sleep(0.05)
  p2 <- ts_quiet_run(tarshare_run({
    p <- tempfile(fileext = ".bin"); file.copy(s, p); p
  }, store = st, inputs = list(s = tarshare_file(f_src), tag = "m2"), format = "file", owner = o1))
  expect_true(file.exists(p1) && file.exists(p2), info = label)
  pr <- tarshare_mirror_prune(st, max_bytes = 5000)
  expect_identical(pr$removed_entries, 1L, info = label)
  expect_false(file.exists(p1), info = label)
  expect_true(file.exists(p2), info = label)
}

srv <- tarshare_serve(path = file.path(tmp, "srv"), collect_every = Inf)
on.exit(tarshare_stop(srv), add = TRUE)
st_rpc <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_rpc"))
on.exit(tarshare_disconnect(st_rpc), add = TRUE)
check_gc("rpc", st_rpc, file.path(tmp, "srv", "blobs"))

# Verify connection-scoped read_hold protects in-flight fetch on RPC server even after owner release + GC!
big_h <- rep(9.9, 45000)
k_hold <- tarshare_key(big_h + 1, inputs = list(big_h = big_h))
ts_quiet_run(tarshare_run(big_h + 1, store = st_rpc, inputs = list(big_h = big_h), owner = "shared", key = k_hold))
# Simulate client 2 taking a hit (which records read_hold on st_reader's pipe)
st_reader <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_reader"))
on.exit(tarshare_disconnect(st_reader), add = TRUE)
hit <- tarshare:::tarshare_store_call(st_reader, "await", list(key = k_hold, owner = "shared"))
expect_identical(hit$state, "published")
# Shared owner releases pin AND GC runs while st_reader has NOT fetched yet!
tarshare_release(st_rpc, owner = "shared")
gc_hold <- tarshare_collect(st_rpc, max_bytes = 0)
expect_identical(as.integer(gc_hold$evicted_runs), 1L)
# Artifact MUST still be alive thanks to st_reader's connection-scoped read_hold!
val_fetched <- tarshare:::tarshare_store_fetch_result(
  st_reader, format = hit$format, artifact_id = hit$artifact_id, size_bytes = hit$size_bytes
)
expect_identical(val_fetched[1:3], c(10.9, 10.9, 10.9))
# Now that fetch released read_hold, next GC deletes the physical artifact!
gc_after <- tarshare_collect(st_rpc, max_bytes = 0)
expect_true(gc_after$deleted_artifacts >= 1L)

# Directory clients use the same GC protocol.
obj_dir <- file.path(tmp, "obj")
on.exit(tarshare_stop(obj_dir), add = TRUE, after = FALSE)
st_obj <- tarshare_connect(obj_dir, mirror = file.path(tmp, "m_obj"))
on.exit(tarshare_disconnect(st_obj), add = TRUE)
check_gc("local", st_obj, file.path(obj_dir, "blobs"))
})
