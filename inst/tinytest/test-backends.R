library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({

tmp <- ts_tempdir("ts-back-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

check_backend <- function(label, st, tmpdir) {
  # Inline fast path + portable hit
  r1 <- ts_capture_events(tarshare_run(x * 3 + nchar(lbl), store = st, inputs = list(x = 14, lbl = label)))
  r2 <- ts_capture_events(tarshare_run(z * 3 + nchar(tag), store = st, inputs = list(z = 14, tag = label)))
  expect_identical(r1$value, 42 + nchar(label), info = label)
  expect_identical(r2$value, 42 + nchar(label), info = label)
  expect_identical(r1$events, c("compute", "publish"), info = label)
  expect_identical(r2$events, "hit", info = label)

  # Deterministic RNG seed across identical keys
  u1 <- ts_quiet_run(tarshare_run(stats::runif(5), store = st, inputs = list(tag = paste0("rng1-", label))))
  u2 <- ts_quiet_run(tarshare_run(stats::runif(5), store = st, inputs = list(tag = paste0("rng1-", label))))
  expect_identical(u1, u2, info = label)

  # Large RDS > 256 KiB -> CAS blob path
  big <- rep(as.numeric(1:100), 1000)
  b1 <- ts_capture_events(tarshare_run(big + 7, store = st, inputs = list(big = big)))
  b2 <- ts_capture_events(tarshare_run(big + 7, store = st, inputs = list(big = big)))
  expect_identical(b1$value, b2$value, info = label)
  expect_identical(b2$events, "hit", info = label)

  # format = "file": multi-file + directory bundle + mirror materialization
  src <- file.path(tmpdir, paste0("in_", label, ".txt"))
  writeLines(c("line1", "line2"), src)
  fp <- ts_quiet_run(tarshare_run({
    d <- tempfile("outd-")
    dir.create(d)
    writeLines(toupper(readLines(inp)), file.path(d, "upper.txt"))
    writeLines("meta", file.path(d, "meta.txt"))
    d
  }, store = st, inputs = list(inp = tarshare_file(src)), format = "file"))
  expect_identical(length(fp), 2L, info = label)
  expect_true(all(file.exists(fp)), info = label)
  upper_f <- fp[basename(fp) == "upper.txt"]
  expect_identical(readLines(upper_f), c("LINE1", "LINE2"), info = label)
  expect_true(startsWith(upper_f, tarshare_path(st, "mirror")), info = label)
}

# 1. Served store (direct local obj data plane)
srv <- tarshare_serve(path = file.path(tmp, "srv"), collect_every = Inf)
on.exit(tarshare_stop(srv), add = TRUE)
st_rpc <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_rpc"), owner = "t1")
on.exit(tarshare_disconnect(st_rpc), add = TRUE)
check_backend("rpc_direct", st_rpc, tmp)

# 2. Served store with forced pure NNG RPC relay (simulate remote host without shared FS)
st_relay <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_relay"), owner = "t2")
on.exit(tarshare_disconnect(st_relay), add = TRUE)
st_relay$direct_obj_name <- NULL
check_backend("rpc_relay", st_relay, tmp)

# Directory clients share a persistent local coordinator.
dir_store <- file.path(tmp, "local_obj")
on.exit(tarshare_stop(dir_store), add = TRUE, after = FALSE)
st_obj1 <- tarshare_connect(dir_store, mirror = file.path(tmp, "m_obj1"), owner = "o1")
st_obj2 <- tarshare_connect(dir_store, mirror = file.path(tmp, "m_obj2"), owner = "o2")
on.exit(tarshare_disconnect(st_obj1), add = TRUE)
on.exit(tarshare_disconnect(st_obj2), add = TRUE)
check_backend("local_obj", st_obj1, tmp)

# Independent handles share one coordinator and published results.
shared_val <- ts_quiet_run(tarshare_run(x * 3 + nchar(lbl), store = st_obj2, inputs = list(x = 14, lbl = "local_obj")))
expect_identical(shared_val, 42 + nchar("local_obj"))

# 4. Path-traversal protection on bundle unpack
expect_error(tarshare:::tarshare_safe_relpath("../escape.txt"), "Unsafe")
expect_error(tarshare:::tarshare_safe_relpath("/etc/passwd"), "Unsafe")

# 5. mTLS (auth_mode = 2) + peer allowlist enforcement
certs <- ts_make_mtls_certs(file.path(tmp, "certs"))
if (!is.null(certs)) {
  srv_tls <- tarshare_serve(
    url = "tls+tcp://127.0.0.1:0",
    tls = list(cert_key = certs$server, ca = certs$ca, peers = "tls:cn:alice"),
    collect_every = Inf
  )
  on.exit(tarshare_stop(srv_tls), add = TRUE)

  # Authorized peer 'alice' succeeds
  st_alice <- tarshare_connect(
    srv_tls$url,
    mirror = file.path(tmp, "m_alice"),
    tls = list(ca = certs$ca, cert_key = certs$alice)
  )
  on.exit(tarshare_disconnect(st_alice), add = TRUE)
  expect_identical(ts_quiet_run(tarshare_run(2 + 2, store = st_alice)), 4)

  # Signed but unlisted peer 'bob' is rejected by peer allowlist
  expect_error({
    st_bob <- tarshare_connect(
      srv_tls$url,
      mirror = file.path(tmp, "m_bob"),
      tls = list(ca = certs$ca, cert_key = certs$bob),
      timeout = 2
    )
    on.exit(tarshare_disconnect(st_bob), add = TRUE)
    tarshare_run(1 + 1, store = st_bob)
  })
}
})
