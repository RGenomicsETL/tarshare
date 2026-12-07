library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({

tmp <- ts_tempdir("ts-id-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

# 1. Context profiles: portable vs strict
ctx_p <- tarshare_context(packages = "stats", extra = list(build = "hg38"), profile = "portable")
ctx_s <- tarshare_context(packages = "stats", extra = list(build = "hg38"), profile = "strict")
expect_identical(ctx_p$profile, "portable")
expect_identical(ctx_s$profile, "strict")
expect_true(is.null(ctx_p$platform$sysname))
expect_true(nzchar(ctx_s$platform$sysname))
expect_error(tarshare_context(packages = "definitely_not_a_real_pkg_xyz"), "not installed")

# 2. Portable alpha-normalization of explicit inputs
k1 <- tarshare_key(x * 2 + y, inputs = list(x = 10, y = 5), profile = "portable")
k2 <- tarshare_key(a * 2 + b, inputs = list(a = 10, b = 5), profile = "portable")
k3 <- tarshare_key(a * 2 + b, inputs = list(a = 10, b = 6), profile = "portable")
expect_identical(k1, k2)
expect_false(identical(k1, k3))

# Strict profile keeps variable names distinct
ks1 <- tarshare_key(x * 2 + y, inputs = list(x = 10, y = 5), profile = "strict")
ks2 <- tarshare_key(a * 2 + b, inputs = list(a = 10, b = 5), profile = "strict")
expect_false(identical(ks1, ks2))

# 3. Closure + transitive helper capture + srcref invariance
helper <- function(z) z + scale_factor
scale_factor <- 3
kh1 <- tarshare_key(helper(x), inputs = list(x = 10))
scale_factor <- 4
kh2 <- tarshare_key(helper(x), inputs = list(x = 10))
expect_false(identical(kh1, kh2))

# 4. Real R objects: lm, formula, NSE subset, and data.table .internal.selfref
df <- data.frame(x = 1:8, y = 3 * (1:8) + 2)
fit1 <- local({ lm(y ~ x, data = df) })
fit2 <- local({ noise <- 123; lm(y ~ x, data = df) })
expect_identical(
  tarshare_key(coef(m), inputs = list(m = fit1)),
  tarshare_key(coef(m), inputs = list(m = fit2))
)
# NSE expression with unbound column name works cleanly
expect_true(nzchar(tarshare_key(subset(df, x > 3), inputs = list(df = df))))

# Synthetic data.table with .internal.selfref externalptr (works even if data.table not installed)
dt_fake <- structure(
  data.frame(a = 1:3, b = c("x", "y", "z"), stringsAsFactors = FALSE),
  class = c("data.table", "data.frame"),
  .internal.selfref = methods::new("externalptr")
)
expect_true(nzchar(tarshare_key(nrow(d), inputs = list(d = dt_fake))))
packed_dt <- tarshare:::tarshare_pack_rds(dt_fake)
restored_dt <- tarshare:::tarshare_unpack_rds_raw(packed_dt$inline)
expect_true(inherits(restored_dt, "data.table"))
expect_identical(restored_dt$a, 1:3)

# Raw externalptr outside data.table is still rejected cleanly
expect_error(
  tarshare_key(x, inputs = list(x = methods::new("externalptr"))),
  "externalptr"
)

# 5. tarshare_file: content-addressed identity + immutable vctrs semantics
f1 <- file.path(tmp, "a.txt")
f2 <- file.path(tmp, "b.txt")
f3 <- file.path(tmp, "c.txt")
writeLines("same-content", f1)
writeLines("same-content", f2)
writeLines("other-content", f3)

tf1 <- tarshare_file(c(input = f1))
tf2 <- tarshare_file(c(input = f2))
tf3 <- tarshare_file(c(input = f3))
expect_identical(
  tarshare_key(readLines(f), inputs = list(f = tf1)),
  tarshare_key(readLines(f), inputs = list(f = tf2))
)
expect_false(identical(
  tarshare_key(readLines(f), inputs = list(f = tf1)),
  tarshare_key(readLines(f), inputs = list(f = tf3))
))

# Subsetting, concatenation, immutability
both <- c(tf1, tf3)
expect_true(inherits(both, "tarshare_file"))
expect_identical(length(both), 2L)
expect_identical(as.character(both[1L]), as.character(tf1))
expect_identical(vctrs::vec_c(tf1, tf3), both)
expect_error(c(tf1, f2), "tarshare_file")
expect_error({ both[1L] <- f2 }, "immutable")
expect_error({ length(both) <- 1L }, "immutable")

# Directory hashing via tarshare_file()
subd <- file.path(tmp, "sub")
dir.create(subd)
writeLines("one", file.path(subd, "1.txt"))
tf_dir1 <- tarshare_file(subd)
writeLines("two", file.path(subd, "1.txt"))
tf_dir2 <- tarshare_file(subd)
expect_false(identical(attr(tf_dir1, "tarshare_id"), attr(tf_dir2, "tarshare_id")))
})
