source("helper-tarshare.R")

# Objects travel as raw bytes. Every byte value, NUL included, and sizes on
# both sides of a chunk boundary come back unchanged through a second client.
for_each_store(function(fixture) {
  chunk <- tarshare:::tarshare_chunk_size
  sizes <- c(0, 1, chunk - 1, chunk, chunk + 1, 2 * chunk)
  store <- fixture$store
  other <- if (is.null(fixture$server)) store else client_of(fixture, "other")
  on.exit(if (!identical(other, store)) tarshare_disconnect(other), add = TRUE)
  for (size in sizes) {
    file <- tempfile()
    writeBin(as.raw(seq_len(size) %% 256), file)
    object <- tarshare:::tarshare_upload(store, file)
    expect_identical(object, tarshare:::tarshare_chunks(file)$hash, info = paste(size, "bytes"))
    expect_identical(tarshare:::tarshare_rpc(store, "stat", list(hash = object))$chunks,
                     as.integer(max(1, ceiling(size / chunk))), info = paste(size, "bytes"))
    copy <- tarshare:::tarshare_download(other, object, dirname(tempfile()))
    expect_identical(readBin(copy, "raw", size + 1), readBin(file, "raw", size + 1),
                     info = paste(size, "bytes"))
    unlink(c(file, copy))
  }
})

# A chunk travels as the body after its JSON fields; its bytes reach the
# server unchanged and are read back as the reply.
(function() {
  fixture <- store_fixture()
  on.exit(store_cleanup(fixture))
  store <- fixture$store
  bytes <- as.raw(c(0x00, 0x22, 0x5c, 0x0a, 0xff, 0x00))
  hash <- digest::digest(digest::digest(bytes, algo = "sha256", serialize = FALSE),
                         algo = "sha256", serialize = FALSE)
  tarshare:::tarshare_rpc(store, "put", list(hash = hash, seq = 0L), body = bytes)
  expect_true(tarshare:::tarshare_rpc(store, "put_end", list(hash = hash, chunks = 1L)))
  expect_identical(tarshare:::tarshare_rpc(store, "get", list(hash = hash, seq = 0L), raw = TRUE),
                   bytes)
})()
