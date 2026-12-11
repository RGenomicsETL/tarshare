library(tinytest)
library(tarshare)
source("helper-tarshare.R")

minio_bin <- Sys.which("minio")
if (!nzchar(minio_bin) && file.exists("/root/go/bin/minio")) {
  minio_bin <- "/root/go/bin/minio"
}
if (!nzchar(minio_bin) || !file.exists(minio_bin)) {
  exit_file("minio binary not installed; skipping live S3 integration tests.")
}

local({
tmp <- ts_tempdir("ts-minio-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

data_dir <- file.path(tmp, "data")
dir.create(file.path(data_dir, "tsbucket"), recursive = TRUE)
port <- 19390L + (Sys.getpid() %% 500L)
cport <- port + 500L
log_f <- file.path(tmp, "minio.log")

pid_cmd <- sprintf(
  "MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin %s server %s --address 127.0.0.1:%d --console-address 127.0.0.1:%d >%s 2>&1 & echo $!",
  shQuote(minio_bin), shQuote(data_dir), port, cport, shQuote(log_f)
)
minio_pid <- trimws(system(pid_cmd, intern = TRUE)[1L])
on.exit(try(system2("kill", minio_pid, stdout = FALSE, stderr = FALSE), silent = TRUE), add = TRUE)

# Wait for MinIO readiness
ready <- FALSE
for (i in 1:40) {
  rc <- system2("curl", c("-sf", sprintf("http://127.0.0.1:%d/minio/health/live", port)),
                stdout = FALSE, stderr = FALSE)
  if (rc == 0L) { ready <- TRUE; break }
  Sys.sleep(0.25)
}
if (!ready) return(invisible(NULL))

s3_opts <- list(
  endpoint = sprintf("http://127.0.0.1:%d", port),
  region = "us-east-1",
  access_key = "minioadmin",
  secret_key = "minioadmin",
  path_style = TRUE
)

# Direct S3 transfers share the coordinator's durable protocol and GC.
srv_s3 <- tarshare_serve(path = file.path(tmp, "srv_direct"),
                         obj_root = "s3://tsbucket/direct", obj_options = s3_opts,
                         collect_every = Inf)
on.exit(tarshare_stop(srv_s3), add = TRUE)
st_s3 <- tarshare_connect(srv_s3$url, mirror = file.path(tmp, "m_s3"),
                          owner = "s3o", obj_options = s3_opts)
expect_true(!is.null(st_s3$direct_obj_name))
on.exit(tarshare_disconnect(st_s3), add = TRUE)

expect_identical(ts_quiet_run(tarshare_run(x + 7, store = st_s3, inputs = list(x = 35))), 42)
big <- rep(as.numeric(1:100), 1000)
expect_identical(ts_quiet_run(tarshare_run(big * 2, store = st_s3, inputs = list(big = big)))[1:3], c(2, 4, 6))

h <- tarshare_dispatch("job", list(a = 5L), store = st_s3, key = "s3-dur")
handlers <- list(job = function(a) {
  x <- tarshare_step("s1", a * 3L)
  m <- tarshare_wait_signal("ok")
  x + m
})
ts_quiet_run(tarshare_worker(st_s3, handlers, max_runs = 1L, poll = 0.02, idle_timeout = 1))
expect_identical(tarshare_status(h)$state, "suspended")
tarshare_signal(h, "ok", payload = 10L)
ts_quiet_run(tarshare_worker(st_s3, handlers, max_runs = 1L, poll = 0.02, idle_timeout = 1))
expect_identical(tarshare_await(h, timeout = 2), 25L)

tarshare_release(st_s3, owner = "s3o")
gc_res <- tarshare_collect(st_s3, max_bytes = 0)
expect_true(gc_res$evicted_runs >= 2L && gc_res$deleted_artifacts >= 1L)

# Clients without S3 credentials relay bytes through the coordinator.
srv <- tarshare_serve(path = file.path(tmp, "srv"), obj_root = "s3://tsbucket/served",
                      obj_options = s3_opts, collect_every = Inf)
on.exit(tarshare_stop(srv), add = TRUE)
st_rel <- tarshare_connect(srv$url, mirror = file.path(tmp, "m_rel"))
on.exit(tarshare_disconnect(st_rel), add = TRUE)
expect_true(is.null(st_rel$direct_obj_name))
expect_identical(ts_quiet_run(tarshare_run(big * 4, store = st_rel, inputs = list(big = big)))[1:3], c(4, 8, 12))
expect_identical(ts_quiet_run(tarshare_run(big * 4, store = st_rel, inputs = list(big = big)))[1:3], c(4, 8, 12))
})
