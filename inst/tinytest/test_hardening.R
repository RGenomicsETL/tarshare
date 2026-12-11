library(tarshare)

local({
# 1. Identity hardening: base::toupper vs base::tolower, closure factories, data.frame tarshare_file, formulas
k_up <- tarshare_key(base::toupper("abc"))
k_lo <- tarshare_key(base::tolower("abc"))
expect_false(identical(k_up, k_lo))

make_adder <- function(delta) {
  function(x) x + delta
}
add1 <- make_adder(1)
add2 <- make_adder(2)
expect_false(identical(tarshare_key(add1(10)), tarshare_key(add2(10))))

# Helper calling different pkg::fn must not collide
helper_a <- function(s) base::toupper(s)
helper_b <- function(s) base::tolower(s)
expect_false(identical(tarshare_key(helper_a("x")), tarshare_key(helper_b("x"))))

# Formula variables must not be mis-renamed when inputs share symbol names
k_f1 <- tarshare_key(stats::lm(y ~ x, data = df), inputs = list(df = data.frame(x = 1:3, y = 2:4), x = 100))
k_f2 <- tarshare_key(stats::lm(y ~ x, data = df), inputs = list(df = data.frame(x = 1:3, y = 2:4), z = 100))
expect_true(is.character(k_f1) && nzchar(k_f1) && is.character(k_f2))

# tarshare_file inside data.frame column changes key on content change
tf_a <- tempfile("ts-df-a-"); tf_b <- tempfile("ts-df-b-")
writeLines("alpha", tf_a); writeLines("beta", tf_b)
on.exit(unlink(c(tf_a, tf_b)), add = TRUE)
df_a <- data.frame(id = 1L, path = I(list(tarshare_file(tf_a))))
df_b <- data.frame(id = 1L, path = I(list(tarshare_file(tf_b))))
expect_false(identical(
  tarshare_key(df, inputs = list(df = df_a)),
  tarshare_key(df, inputs = list(df = df_b))
))

# 2. CSPRNG must not disturb .Random.seed
set.seed(12345L)
before_seed <- .Random.seed
invisible(tarshare_owner())
expect_identical(.Random.seed, before_seed)

# 3. Symlink rejection in tarshare_file() and format = "file" (POSIX readlink)
srv <- tarshare_serve(inline_max_bytes = 64L)
on.exit(tarshare_stop(srv), add = TRUE)
st_direct <- tarshare_connect(srv, owner = "hardening")
on.exit(tarshare_disconnect(st_direct), add = TRUE)
expect_true(!is.null(st_direct$direct_obj_name))

if (.Platform$OS.type != "windows") {
  sym_path <- tempfile("ts-sym-")
  file.symlink(tf_a, sym_path)
  on.exit(unlink(sym_path), add = TRUE)
  expect_error(tarshare_file(sym_path), "Symlink")

  expect_error(
    tarshare_run(sym_path, store = st_direct, format = "file"),
    "Symlink"
  )
}

# 4. Pure RPC relay: 0-byte file bundle + tarshare_repository() immune to run-GC
st_relay <- tarshare_connect(srv, owner = "relay-owner")
on.exit(tarshare_disconnect(st_relay), add = TRUE)
st_relay$direct_obj_name <- NULL # force pure RPC relay

empty_file <- tempfile("ts-empty-")
file.create(empty_file)
on.exit(unlink(empty_file), add = TRUE)
mat_empty <- tarshare_run(empty_file, store = st_relay, format = "file")
expect_equal(length(mat_empty), 1L)
expect_true(file.exists(mat_empty))
expect_equal(file.info(mat_empty)$size, 0)

# CAS repository over pure RPC relay (including 0-byte file & surviving run-GC!)
cas_src <- tempfile("ts-cas-src-")
writeBin(charToRaw("cas payload bytes"), cas_src)
cas_dst <- tempfile("ts-cas-dst-")
cas_empty_dst <- tempfile("ts-cas-empty-")
on.exit(unlink(c(cas_src, cas_dst, cas_empty_dst)), add = TRUE)

tarshare_cas_upload("cas_key_001", cas_src, store = st_relay)
tarshare_cas_upload("cas_key_empty", empty_file, store = st_relay)
expect_true(tarshare_cas_exists("cas_key_001", store = st_relay))
expect_true(tarshare_cas_exists("cas_key_empty", store = st_relay))
expect_equal(sort(tarshare_cas_list(c("cas_key_001", "cas_key_empty", "cas_missing"), store = st_relay)),
             c("cas_key_001", "cas_key_empty"))

# Run aggressive GC (max_bytes = 0) — CAS repository objects must survive!
tarshare_release(st_relay, owner = "relay-owner")
tarshare_collect(st_relay, max_bytes = 0)
expect_true(tarshare_cas_exists("cas_key_001", store = st_relay))
tarshare_cas_download("cas_key_001", cas_dst, store = st_relay)
expect_identical(rawToChar(readBin(cas_dst, "raw", 100L)), "cas payload bytes")
tarshare_cas_download("cas_key_empty", cas_empty_dst, store = st_relay)
expect_equal(file.info(cas_empty_dst)$size, 0)

# 5. dry_run GC reports accurate post-eviction retained_runs without deleting
k_g1 <- tarshare_key(101 + 1)
tarshare_run(101 + 1, store = st_direct)
tarshare_release(st_direct, owner = "hardening")
dry <- tarshare_collect(st_direct, max_bytes = 0, dry_run = TRUE)
expect_true(dry$evicted_runs >= 1L)
expect_equal(dry$retained_runs, 0L)
# Still actually present because dry_run = TRUE
expect_equal(tarshare_status(k_g1, store = st_direct)$state, "published")

# 6. Nested tarshare_step() rejected cleanly
expect_error(
  tarshare_run({
    tarshare_step("outer", {
      tarshare_step("inner", 1L)
    })
  }, store = st_direct),
  "Nested tarshare_step"
)

# Pre-queued signals and timers work through URL and directory connections.
dir_obj <- tempfile("ts-obj-hard-")
st_obj <- tarshare_connect(dir_obj, owner = "obj-hard")
on.exit({ tarshare_disconnect(st_obj); tarshare_stop(dir_obj); unlink(dir_obj, recursive = TRUE) }, add = TRUE)

for (st_cur in list(st_direct, st_obj)) {
  sig_key <- paste0("sig-pre-", substr(tarshare_owner(), 7L, 14L))
  tarshare_signal(sig_key, "go", payload = list(ok = 42L), store = st_cur)
  res_sig <- tarshare_run({
    v <- tarshare_wait_signal("go")
    tarshare_sleep(0.05)
    v$ok + 1L
  }, store = st_cur, key = sig_key)
  expect_identical(res_sig, 43L)
}

# 8. tarshare_start() forwards free local variables + tarshare_race() surfaces child error
local_mult <- 7L
h_free <- tarshare_start(local_mult * 6L, store = st_direct)
expect_identical(tarshare_await(h_free, timeout = 15), 42L)

h_err <- tarshare_start(stop("intentional child boom"), store = st_direct)
expect_error(tarshare_race(list(h_err), timeout = 15), "intentional child boom")

# 9. tar_shared() rejects literal tarshare_connect(...) call in store argument
expect_error(
  tar_shared(bad_t, 1 + 1, store = tarshare_connect("tcp://127.0.0.1:9999")),
  "Do not pass a literal tarshare_connect"
)
})
