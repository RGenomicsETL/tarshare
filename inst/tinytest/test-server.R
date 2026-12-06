source("helper-tarshare.R")

# Server restart, DuckLake object stores, TLS and listen URL checks.

# a restarted server keeps results and step records; leases do not survive
(function() {
  root <- tempfile("tarshare-restart-")
  on.exit(unlink(root, recursive = TRUE))
  server <- tarshare_serve(file.path(root, "store"))
  store <- tarshare_connect(url = server$url, mirror = file.path(root, "mirror"))
  value <- suppressMessages(tarshare_run(1:3, store))
  key <- strrep("f", 64L)
  expect_identical(tarshare:::tarshare_rpc(store, "claim", list(key = key, owner = "t"))$state,
                   "leased")
  object <- tarshare:::tarshare_store_value(store, list(schema = 1L, format = "rds", value = "s"))
  tarshare:::tarshare_rpc(store, "step_record", list(key = key, name = "s", object = object))
  tarshare_disconnect(store)
  tarshare_stop(server)

  server <- tarshare_serve(file.path(root, "store"))
  on.exit(tarshare_stop(server), add = TRUE, after = FALSE)
  store <- tarshare_connect(url = server$url, mirror = file.path(root, "mirror-2"))
  on.exit(tarshare_disconnect(store), add = TRUE, after = FALSE)
  expect_identical(events_of(tarshare_run(1:3, store))$events, "hit")
  expect_identical(tarshare:::tarshare_rpc(store, "claim", list(key = key, owner = "t"))$state,
                   "leased")
  expect_identical(tarshare:::tarshare_rpc(store, "step_begin",
                                           list(key = key, name = "s"))$object, object)
})()

# content objects in a DuckLake on a local path, and on S3 when configured
lake_suite <- function(lake, root) {
  server <- tarshare_serve(file.path(root, "store"), objects = lake)
  store <- tarshare_connect(url = server$url, mirror = file.path(root, "mirror"))
  on.exit({
    tarshare_disconnect(store)
    tarshare_stop(server)
  })
  expect_identical(events_of(tarshare_run(seq_len(3e5) + 0.5, store))$events, "compute")
  other <- tarshare_connect(url = server$url, mirror = file.path(root, "other"))
  on.exit(tarshare_disconnect(other), add = TRUE, after = FALSE)
  hit <- events_of(tarshare_run(seq_len(3e5) + 0.5, other))
  expect_identical(hit$events, "hit")
  expect_identical(hit$value, seq_len(3e5) + 0.5)
  path <- suppressMessages(tarshare_run({
    writeLines("lake", tarshare_path("x.txt"))
    tarshare_path("x.txt")
  }, other, format = "file"))
  expect_identical(readLines(path), "lake")
  objects <- function() {
    DBI::dbGetQuery(server$con, "SELECT count(DISTINCT hash) AS n FROM lake.objects")$n
  }
  expect_identical(objects(), 2)
  tarshare_release(store)
  tarshare_collect(store)
  expect_identical(objects(), 0)
  if (dir.exists(lake$data_path)) {
    expect_identical(list.files(lake$data_path, recursive = TRUE), character())
  }
}

# A host database of the package stays open, like every database ducknng serves.
lake_available <- tryCatch({
  con <- tarshare:::tarshare_host()
  DBI::dbExecute(con, "INSTALL ducklake")
  DBI::dbExecute(con, "LOAD ducklake")
  TRUE
}, error = function(error) FALSE)

if (!lake_available) {
  message("Skipping DuckLake tests: the ducklake extension cannot be installed.")
} else {
  (function() {
    root <- tempfile("tarshare-lake-")
    on.exit(unlink(root, recursive = TRUE))
    dir.create(root)
    lake_suite(tarshare_lake(file.path(root, "data"), file.path(root, "catalog.ducklake")), root)
  })()
}

s3 <- Sys.getenv(c("TARSHARE_TEST_S3_ENDPOINT", "TARSHARE_TEST_S3_KEY_ID",
                   "TARSHARE_TEST_S3_SECRET", "TARSHARE_TEST_S3_BUCKET"))
if (lake_available && all(nzchar(s3))) (function() {
  root <- tempfile("tarshare-s3-")
  on.exit(unlink(root, recursive = TRUE))
  dir.create(root)
  prefix <- paste0("s3://", s3[[4L]], "/", basename(root), "/")
  secret <- sprintf(paste(
    "CREATE OR REPLACE SECRET tarshare_test (TYPE s3, KEY_ID '%s', SECRET '%s',",
    "ENDPOINT '%s', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
  ), s3[[2L]], s3[[3L]], s3[[1L]])
  lake_suite(tarshare_lake(prefix, file.path(root, "catalog.ducklake"),
                           setup = c("INSTALL httpfs", "LOAD httpfs", secret)), root)
})()

# listen URLs off loopback need TLS or an explicit opt-out
expect_error(tarshare_serve(url = "tcp://0.0.0.0:0"), "loopback")
expect_error(tarshare_connect(url = "tcp://192.0.2.1:9"), "loopback")
expect_error(tarshare_serve(url = "tls+tcp://127.0.0.1:0"), "needs tls")
expect_error(tarshare_connect(url = "http://127.0.0.1:9"), "tcp://")
expect_error(tarshare_connect(), "exactly one")

# a TLS store serves a client that trusts its certificate authority and
# refuses one that does not
if (nzchar(Sys.which("openssl"))) (function() {
  root <- tempfile("tarshare-tls-")
  dir.create(root)
  on.exit(unlink(root, recursive = TRUE))
  pem <- function(name) file.path(root, name)
  openssl <- function(...) {
    status <- system2("openssl", c(...), stdout = FALSE, stderr = FALSE)
    if (status != 0L) stop("openssl failed")
  }
  extension <- pem("san.ext")
  writeLines("subjectAltName=IP:127.0.0.1", extension)
  for (ca in c("ca", "other-ca")) {
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
            "-subj", paste0("/CN=", ca), "-keyout", pem(paste0(ca, ".key")),
            "-out", pem(paste0(ca, ".pem")))
  }
  openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=127.0.0.1",
          "-keyout", pem("server.key"), "-out", pem("server.csr"))
  openssl("x509", "-req", "-in", pem("server.csr"), "-CA", pem("ca.pem"),
          "-CAkey", pem("ca.key"), "-CAcreateserial", "-days", "2",
          "-extfile", extension, "-out", pem("server.pem"))
  writeLines(c(readLines(pem("server.pem")), readLines(pem("server.key"))),
             pem("server-key.pem"))
  server <- tarshare_serve(file.path(root, "store"), url = "tls+tcp://127.0.0.1:0",
                           tls = list(cert_key = pem("server-key.pem")))
  on.exit(tarshare_stop(server), add = TRUE, after = FALSE)
  expect_true(startsWith(server$url, "tls+tcp://127.0.0.1:"))
  store <- tarshare_connect(url = server$url, mirror = file.path(root, "mirror"),
                            tls = list(ca = pem("ca.pem")))
  on.exit(tarshare_disconnect(store), add = TRUE, after = FALSE)
  expect_identical(suppressMessages(tarshare_run(1 + 1, store)), 2)
  untrusted <- tarshare_connect(url = server$url, mirror = file.path(root, "untrusted"),
                                tls = list(ca = pem("other-ca.pem")), timeout = 2)
  on.exit(tarshare_disconnect(untrusted), add = TRUE, after = FALSE)
  expect_error(suppressMessages(tarshare_run(1 + 1, untrusted)),
               class = "tarshare_transport_error")
  plain <- tarshare_connect(url = sub("^tls\\+", "", server$url),
                            mirror = file.path(root, "plain"), timeout = 2)
  on.exit(tarshare_disconnect(plain), add = TRUE, after = FALSE)
  expect_error(suppressMessages(tarshare_run(1 + 1, plain)), class = "tarshare_transport_error")
})()
