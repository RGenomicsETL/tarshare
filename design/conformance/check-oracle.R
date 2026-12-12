args <- commandArgs(trailingOnly = TRUE)
if (length(args) != 2L) stop("Usage: check-oracle.R SOURCE_DIR EVIDENCE_DIR")
root <- normalizePath(args[[1L]], mustWork = TRUE)
out <- normalizePath(args[[2L]], mustWork = TRUE)
cases <- list(
  "broken-publish" = c("stale-publish", "missing_oracle_table"),
  "wrong-claim-state" = c("read-hold", "expected busy"),
  "wrong-lease-epoch" = c("read-hold", "Lease epoch disagrees")
)
results <- list()
for (control in names(cases)) {
  config <- cases[[control]]
  log <- file.path(out, paste0("oracle-", control, ".log"))
  manifest_path <- file.path(out, paste0("manifest-", control, ".json"))
  if (unlink(manifest_path) != 0L) stop("Could not clear previous oracle evidence: ", manifest_path)
  status <- system2(file.path(R.home("bin"), "Rscript"), c(
    shQuote(file.path(root, "design/conformance/check.R")), shQuote(root), shQuote(out), config[[1L]], control
  ), stdout = log, stderr = log)
  if (!file.exists(manifest_path)) stop("Oracle control did not produce fresh evidence; see ", log)
  manifest <- jsonlite::read_json(manifest_path)
  result <- manifest$results[[1L]]
  stopifnot(status == 1L, !manifest$expectation_met, !result$conforms,
            !result$mutation_rejected, result$model_matches, !is.null(result$driver_error),
            grepl(config[[2L]], result$driver_error, fixed = TRUE))
  results[[control]] <- result
  cat(control, "rejected without mutant credit\n")
}
jsonlite::write_json(results, file.path(out, "oracle-results.json"), auto_unbox = TRUE, pretty = TRUE, null = "null")
