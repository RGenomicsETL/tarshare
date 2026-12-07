# Shared test helpers for tarshare v2 tinytest suite.

ts_tempdir <- function(prefix = "ts-test-") {
  d <- tempfile(prefix)
  dir.create(d, recursive = TRUE)
  d
}

ts_quiet_run <- function(expr) {
  suppressMessages(force(expr))
}

ts_capture_events <- function(expr) {
  evs <- character()
  val <- withCallingHandlers(
    force(expr),
    tarshare_event = function(e) {
      evs <<- c(evs, e$event)
      invokeRestart("muffleMessage")
    }
  )
  list(value = val, events = evs)
}

# Generate self-signed CA + server + two client certs (alice, bob) using openssl if available.
ts_make_mtls_certs <- function(dir) {
  if (!nzchar(Sys.which("openssl"))) return(NULL)
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  run_ssl <- function(args) {
    rc <- system2("openssl", args, stdout = FALSE, stderr = FALSE)
    rc == 0L
  }
  ca_key <- file.path(dir, "ca.key")
  ca_crt <- file.path(dir, "ca.crt")
  if (!run_ssl(c("req", "-x509", "-newkey", "rsa:2048", "-nodes",
                 "-keyout", ca_key, "-out", ca_crt, "-days", "2",
                 "-subj", "/CN=tarshare-test-ca"))) return(NULL)

  make_leaf <- function(name, san = NULL) {
    k <- file.path(dir, paste0(name, ".key"))
    csr <- file.path(dir, paste0(name, ".csr"))
    crt <- file.path(dir, paste0(name, ".crt"))
    pem <- file.path(dir, paste0(name, ".pem"))
    ext <- file.path(dir, paste0(name, ".ext"))
    if (!run_ssl(c("req", "-newkey", "rsa:2048", "-nodes",
                   "-keyout", k, "-out", csr, "-subj", paste0("/CN=", name)))) return(NULL)
    if (!is.null(san)) {
      writeLines(paste0("subjectAltName=", san), ext)
      ok <- run_ssl(c("x509", "-req", "-in", csr, "-CA", ca_crt, "-CAkey", ca_key,
                      "-CAcreateserial", "-out", crt, "-days", "2", "-extfile", ext))
    } else {
      ok <- run_ssl(c("x509", "-req", "-in", csr, "-CA", ca_crt, "-CAkey", ca_key,
                      "-CAcreateserial", "-out", crt, "-days", "2"))
    }
    if (!ok) return(NULL)
    writeLines(c(readLines(crt, warn = FALSE), readLines(k, warn = FALSE)), pem)
    pem
  }

  srv_pem <- make_leaf("localhost", san = "DNS:localhost,IP:127.0.0.1")
  alice_pem <- make_leaf("alice")
  bob_pem <- make_leaf("bob")
  if (is.null(srv_pem) || is.null(alice_pem) || is.null(bob_pem)) return(NULL)
  list(ca = ca_crt, server = srv_pem, alice = alice_pem, bob = bob_pem)
}
