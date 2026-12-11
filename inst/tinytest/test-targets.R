library(tinytest)
library(tarshare)
source("helper-tarshare.R")

local({

tmp <- ts_tempdir("ts-targets-")
on.exit(unlink(tmp, recursive = TRUE), add = TRUE)

old_ask <- Sys.getenv("TAR_ASK", unset = NA_character_)
Sys.setenv(TAR_ASK = "false")
on.exit({
  if (is.na(old_ask)) Sys.unsetenv("TAR_ASK") else Sys.setenv(TAR_ASK = old_ask)
}, add = TRUE)

proj <- file.path(tmp, "proj")
dir.create(proj)
old_wd <- setwd(proj)
on.exit(setwd(old_wd), add = TRUE)

src_f <- normalizePath(file.path(proj, "input.txt"), winslash = "/", mustWork = FALSE)
writeLines(c("one", "two"), src_f)

writeLines(c(
  "library(targets)",
  "library(tarshare)",
  "list(",
  "  tar_shared(x, 10 + 5),",
  "  tar_shared(y, x * 2),",
  sprintf("  tar_shared(f_out, { p <- tempfile(fileext = '.txt'); writeLines(toupper(readLines(%s)), p); p }, format = 'file'),", deparse(src_f)),
  "  tar_target(z_cas, y + 1, repository = tarshare_repository())",
  ")"
), "_targets.R")

on.exit(tarshare_stop(file.path(tmp, "store1_secret_path")), add = TRUE, after = FALSE)
st1 <- tarshare_connect(file.path(tmp, "store1_secret_path"), mirror = file.path(tmp, "mirror_cache"), owner = "pipelineA")
on.exit({ tarshare_use_store(NULL); tarshare_disconnect(st1) }, add = TRUE)
tarshare_use_store(st1)

ts_quiet_run(targets::tar_make(callr_function = NULL, reporter = "silent"))
expect_identical(targets::tar_read(x), 15)
expect_identical(targets::tar_read(y), 30)
expect_identical(readLines(targets::tar_read(f_out)), c("ONE", "TWO"))
expect_identical(targets::tar_read(z_cas), 31)

# 1. Verify NO store paths, URLs, or credentials leaked into _targets/meta/meta
meta_text <- paste(readLines("_targets/meta/meta", warn = FALSE), collapse = "\n")
expect_false(grepl("store1_secret_path", meta_text, fixed = TRUE))

# 2. Switch default store to a served store -> tar_shared() targets (x, y, f_out) NOT invalidated!
srv <- tarshare_serve(collect_every = Inf)
on.exit(tarshare_stop(srv), add = TRUE)
st2 <- tarshare_connect(srv$url, owner = "pipelineA")
on.exit(tarshare_disconnect(st2), add = TRUE)
tarshare_use_store(st2)
outdated <- targets::tar_outdated(callr_function = NULL)
expect_identical(outdated, "z_cas")

# Switch back to st1 -> zero outdated targets
tarshare_use_store(st1)
expect_identical(length(targets::tar_outdated(callr_function = NULL)), 0L)

# 3. tarshare_sync_targets() pins exact live keys
synced <- tarshare_sync_targets(st1, targets_store = "_targets", owner = "pipelineA")
expect_identical(as.integer(synced$pinned), 3L)
})
