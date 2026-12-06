source("helper-tarshare.R")

# A 256 MiB file result round trips through a served store. Set
# TARSHARE_TEST_LARGE to run it.
if (!nzchar(Sys.getenv("TARSHARE_TEST_LARGE"))) exit_file("TARSHARE_TEST_LARGE is not set")

(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  # Mebibyte i holds bytes (j + i) mod 256; each is a slice of one buffer.
  buffer <- as.raw(rep_len(0:255, 2^20 + 256))
  produce <- function() {
    path <- tarshare_path("large.bin")
    output <- file(path, "wb")
    for (i in seq_len(256)) writeBin(buffer[(i %% 256) + seq_len(2^20)], output)
    close(output)
    path
  }
  run <- function(store) suppressMessages(tarshare_run(produce(), store, format = "file"))
  upload <- system.time(path <- run(fixture$store))[["elapsed"]]
  other <- client_of(fixture, "other")
  on.exit(tarshare_disconnect(other), add = TRUE, after = FALSE)
  download <- system.time(copy <- run(other))[["elapsed"]]
  expect_identical(file.size(copy), 256 * 2^20)
  expect_identical(tarshare:::tarshare_file_hash(copy), tarshare:::tarshare_file_hash(path))
  message(sprintf("256 MiB: compute and upload %.1f s, download %.1f s", upload, download))
})()
