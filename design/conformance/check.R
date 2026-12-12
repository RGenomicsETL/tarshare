#!/usr/bin/env Rscript
# Check concrete coordinator traces against the Tarshare transition relation.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 2L) stop("Usage: check.R SOURCE_DIR EVIDENCE_DIR [SCENARIOS] [MUTANT]")
root <- normalizePath(args[[1L]], mustWork = TRUE)
out <- args[[2L]]
dir.create(out, recursive = TRUE, showWarnings = FALSE)
out <- normalizePath(out, mustWork = TRUE)
jar <- Sys.getenv("TLA2TOOLS")
if (!nzchar(jar)) stop("TLA2TOOLS must name the pinned tla2tools.jar.")
jar <- normalizePath(jar, mustWork = TRUE)
selected <- if (length(args) > 2L) strsplit(args[[3L]], ",", fixed = TRUE)[[1L]] else
  c("read-hold", "upload-hold", "stale-publish", "epoch-reuse")
mutant <- if (length(args) > 3L) args[[4L]] else "none"
stopifnot(length(selected) > 0L, all(selected %in% c("read-hold", "upload-hold", "stale-publish", "epoch-reuse")))
library(tarshare)

check_loaded_source <- function() {
  ns <- asNamespace("tarshare")
  constants <- new.env(parent = baseenv())
  checked <- character()
  for (file in list.files(file.path(root, "R"), pattern = "[.]R$", full.names = TRUE)) {
    for (expr in parse(file, keep.source = FALSE)) {
      if (!is.call(expr) || !identical(expr[[1L]], as.name("<-"))) next
      if (!is.symbol(expr[[2L]])) next
      name <- as.character(expr[[2L]])
      rhs <- expr[[3L]]
      if (startsWith(name, "TARSHARE_")) {
        value <- eval(rhs, envir = constants)
        constants[[name]] <- value
        if (!identical(value, get(name, envir = ns, inherits = FALSE))) stop("Loaded constant differs from source: ", name)
      } else {
        if (!is.call(rhs) || !identical(rhs[[1L]], as.name("function"))) next
        expected <- eval(rhs, envir = baseenv())
        actual <- get(name, envir = ns, inherits = FALSE)
        parts <- lapply(list(expected, actual), function(f) list(formals = deparse(formals(f)), body = deparse(body(f))))
        if (!identical(parts[[1L]], parts[[2L]])) stop("Loaded function differs from source: ", name)
      }
      checked <- c(checked, name)
    }
  }
  sort(checked)
}
checked_definitions <- check_loaded_source()

q <- function(x) encodeString(x, quote = '"')
term <- function(x) if (identical(x, ".none")) "None" else q(x)
tla_set <- function(x) paste0("{", paste(sort(unique(x)), collapse = ", "), "}")
tla_function <- function(x, encode = term) {
  paste0("(", paste(paste0("(", q(names(x)), " :> ", vapply(x, encode, ""), ")"), collapse = " @@ "), ")")
}
replace_once <- function(sql, from, to) {
  hits <- gregexpr(from, sql, fixed = TRUE)[[1L]]
  stopifnot(length(hits) == 1L, hits[[1L]] > 0L)
  sub(from, to, sql, fixed = TRUE)
}

check_trace <- function(folder, trace) {
  n <- length(trace)
  expressions <- vapply(trace, function(x) if (is.null(x$state)) "None" else x$state$tla, "")
  operations <- vapply(trace[-1L], `[[`, "", "action")
  file.copy(file.path(root, "design/spec/Tarshare.tla"), folder, overwrite = TRUE)
  writeLines(c(
    "-------------------------- MODULE Replay --------------------------",
    "EXTENDS Tarshare, TLC, Sequences", "VARIABLE position",
    paste0("Observations == <<", paste(expressions, collapse = ",\n"), ">>"),
    if (length(operations) > 0L) paste0("SelectedAction == CASE ", paste(paste0("position = ", seq_along(operations), " -> ", operations), collapse = "\n [] "), "\n [] OTHER -> FALSE") else "SelectedAction == FALSE",
    "Projection == [run_state |-> run_state, actions |-> actions, committed |-> committed,",
    " lease |-> lease, epoch |-> epoch, pins |-> pins, read_holds |-> read_holds,",
    " upload_holds |-> upload_holds, conn |-> conn, held_epoch |-> held_epoch,",
    " result |-> result, want |-> want, delivered |-> delivered]",
    "ReplayInit == Init /\\ position = 1 /\\ key = [c \\in Clients |-> \"key\"]",
    " /\\ owner = [c \\in Clients |-> \"team\"] /\\ Projection = Observations[1]",
    "ReplayNext == /\\ position < Len(Observations) /\\ SelectedAction",
    " /\\ position' = position + 1",
    " /\\ (Observations[position + 1] = None \\/ Projection' = Observations[position + 1])",
    "NoCompleteTrace == position < Len(Observations)",
    "=================================================================="
  ), file.path(folder, "Replay.tla"))
  writeLines(c(
    "CONSTANTS", " Clients = {\"c1\", \"c2\", \"c3\"}", " Awaiters = {}",
    " Keys = {\"key\"}", " Owners = {\"team\"}", " Objects = {\"obj1\", \"obj2\"}",
    " None = NoObject", " MaxSteps = 0", " MaxBlips = 3", " MaxGC = 20",
    " MaxSuspends = 0", " MaxCancels = 0", "INIT ReplayInit", "NEXT ReplayNext",
    "CHECK_DEADLOCK FALSE", "INVARIANT TypeOK", "INVARIANT ActionsHaveObjects",
    "INVARIANT StepArtifactsHaveObjects", "INVARIANT LeaseOnLiveConnection",
    "INVARIANT FetchSafe", "INVARIANT OneResult", "INVARIANT PinsHold",
    "INVARIANT NoCompleteTrace"
  ), file.path(folder, "Replay.cfg"))
  old <- setwd(folder)
  on.exit(setwd(old))
  status <- system2("java", c("-XX:ActiveProcessorCount=2", "-XX:+UseParallelGC", "-Xmx1g", "-cp", shQuote(jar),
                             "tlc2.TLC", "-workers", "1", "-seed", "1", "-fp", "0", "-cleanup", "-config", "Replay.cfg", "Replay"),
                    stdout = "tlc.log", stderr = "tlc.log")
  output <- readLines("tlc.log", warn = FALSE)
  if (!as.integer(status) %in% c(0L, 12L)) {
    stop("TLC failed with exit status ", status, "; see ", file.path(folder, "tlc.log"))
  }
  witness <- any(grepl("Invariant NoCompleteTrace is violated", output, fixed = TRUE))
  if (as.integer(status) == 12L && !witness) {
    stop("A model invariant failed; see ", file.path(folder, "tlc.log"))
  }
  as.integer(status) == 12L && witness
}

run_case <- function(scenario) {
  folder <- tempfile(paste0(scenario, "--", mutant, "-"), tmpdir = out)
  dir.create(folder)
  h <- new.env(parent = emptyenv())
  clients <- c("c1", "c2", "c3")
  h$stores <- list()
  h$pipes <- character()
  h$epoch <- 0
  h$held <- setNames(rep(0, 3L), clients)
  h$result <- h$want <- h$delivered <- setNames(rep(".none", 3L), clients)
  h$trace <- list()
  h$receipts <- list()
  h$objects <- character()
  h$methods <- NULL
  original <- getFromNamespace("tarshare_server_verbs", "tarshare")
  factory <- function(...) {
    verbs <- original(...)
    if (mutant %in% c("ignore-read-holds", "ignore-upload-holds")) {
      kind <- if (mutant == "ignore-read-holds") "read" else "upload"
      verbs$methods$collect <- replace_once(verbs$methods$collect,
        "UNION SELECT artifact_id FROM holds", paste0("UNION SELECT artifact_id FROM holds WHERE kind <> '", kind, "'"))
    } else if (mutant == "unfenced-publish") {
      fence <- "      SELECT error('tarshare_epoch_lost:"
      start <- regexpr(fence, verbs$methods$publish, fixed = TRUE)[[1L]]
      stopifnot(start > 0L)
      rest <- substring(verbs$methods$publish, start)
      end <- regexpr("          );", rest, fixed = TRUE)[[1L]] + nchar("          );") - 1L
      verbs$methods$publish <- paste0(substr(verbs$methods$publish, 1L, start - 1L), substring(rest, end + 1L))
      lines <- strsplit(verbs$methods$publish, "\n")[[1L]]
      line <- lines[startsWith(trimws(lines), "AND EXISTS (SELECT 1 FROM leases WHERE key =")]
      stopifnot(length(line) == 1L)
      verbs$methods$publish <- replace_once(verbs$methods$publish, line, ";")
    } else if (mutant == "row-local-epochs") {
      stopifnot(grepl("nextval('fencing_epochs')", verbs$methods$claim, fixed = TRUE))
      verbs$methods <- lapply(verbs$methods, function(sql) gsub("nextval('fencing_epochs')", "epoch + 1", sql, fixed = TRUE))
      verbs$pipe_close <- gsub("nextval('fencing_epochs')", "epoch + 1", verbs$pipe_close, fixed = TRUE)
    } else if (mutant == "broken-publish") {
      verbs$methods$publish <- "USE store; SELECT 1 FROM missing_oracle_table;"
    } else if (mutant == "wrong-claim-state") {
      verbs$methods$claim <- replace_once(verbs$methods$claim, "ELSE 'busy'", "ELSE 'cancelled'")
    } else if (mutant == "wrong-lease-epoch") {
      line <- grep("SELECT key, ", strsplit(verbs$methods$claim, "\n")[[1L]], value = TRUE, fixed = TRUE)
      stopifnot(length(line) == 1L)
      verbs$methods$claim <- replace_once(verbs$methods$claim, line, sub(", epoch,", ", 0,", line, fixed = TRUE))
    } else if (mutant != "none") stop("Unknown implementation mutant: ", mutant)
    h$methods <- verbs$methods
    verbs
  }
  assignInNamespace("tarshare_server_verbs", factory, ns = "tarshare")
  on.exit(assignInNamespace("tarshare_server_verbs", original, ns = "tarshare"), add = TRUE)
  server <- tarshare_serve(path = file.path(folder, "store"), inline_max_bytes = 0L, collect_every = Inf)
  on.exit({
    for (st in h$stores) try(tarshare_disconnect(st), silent = TRUE)
    tarshare_stop(server)
    DBI::dbDisconnect(server$con, shutdown = TRUE)
  }, add = TRUE)
  assignInNamespace("tarshare_server_verbs", original, ns = "tarshare")
  for (c in clients) {
    h$stores[[c]] <- tarshare_connect(server, mirror = file.path(folder, c), owner = "team")
    h$stores[[c]]$direct_obj_name <- NULL
  }
  map_object <- function(id) {
    if (is.na(id) || !nzchar(id)) return(".none")
    label <- unname(h$objects[id])
    if (is.na(label)) stop("Observation contains an unmapped artifact: ", id)
    label
  }
  snapshot <- function() {
    tables <- DBI::dbWithTransaction(server$con, list(
      runs = DBI::dbGetQuery(server$con, "SELECT key, state, epoch, artifact_id FROM runs"),
      leases = DBI::dbGetQuery(server$con, "SELECT key, pipe::VARCHAR AS pipe, epoch FROM leases"),
      holds = DBI::dbGetQuery(server$con, "SELECT pipe::VARCHAR AS pipe, artifact_id, kind FROM holds"),
      pins = DBI::dbGetQuery(server$con, "SELECT owner, key FROM pins"),
      artifacts = DBI::dbGetQuery(server$con, "SELECT id, obj_key FROM artifacts")
    ))
    r <- tables$runs
    if (nrow(r)) h$epoch <- as.numeric(r$epoch[[1L]])
    pipe_client <- function(pipe) {
      c <- unname(h$pipes[pipe])
      if (is.na(c)) stop("Observation contains an unmapped NNG pipe: ", pipe)
      c
    }
    if (nrow(r) > 1L || nrow(tables$leases) > 1L || any(r$key != "key") || any(tables$leases$key != "key")) {
      stop("Observation exceeds the one-key trace bounds.")
    }
    if (nrow(tables$leases) > 0L) {
      lease <- tables$leases[1L, ]
      c <- pipe_client(lease$pipe)
      if (nrow(r) != 1L || r$state[[1L]] != "running" ||
          as.numeric(lease$epoch) != as.numeric(r$epoch) || as.numeric(lease$epoch) != h$held[[c]]) {
        stop("Lease epoch disagrees with the running row or acquiring client's token.")
      }
    }
    committed <- vapply(seq_len(nrow(tables$artifacts)), function(i) {
      f <- file.path(server$obj_root, tables$artifacts$obj_key[[i]])
      if (!file.exists(f) || !identical(tarshare:::tarshare_vfs_sha256_file(f), tables$artifacts$id[[i]])) return(NA_character_)
      map_object(tables$artifacts$id[[i]])
    }, "")
    uploads <- setNames(rep(".none", 3L), clients)
    read_holds <- character()
    for (i in seq_len(nrow(tables$holds))) {
      c <- pipe_client(tables$holds$pipe[[i]])
      obj <- map_object(tables$holds$artifact_id[[i]])
      if (tables$holds$kind[[i]] == "read") read_holds <- c(read_holds, paste0("<<", q(c), ", ", term(obj), ">>")) else {
        if (uploads[[c]] != ".none" && uploads[[c]] != obj) stop("The trace bounds one active upload per client.")
        uploads[[c]] <- obj
      }
    }
    pinned <- vapply(seq_len(nrow(tables$pins)), function(i) paste0("<<", q(tables$pins$owner[[i]]), ", ", q(tables$pins$key[[i]]), ">>"), "")
    connected <- vapply(h$stores, function(st) DBI::dbIsValid(st$con), logical(1))
    fields <- c(
      run_state = tla_function(c(key = if (nrow(r)) r$state[[1L]] else "empty")),
      actions = tla_function(c(key = if (nrow(r)) map_object(r$artifact_id[[1L]]) else ".none")),
      committed = tla_set(vapply(committed[!is.na(committed)], term, "")),
      lease = tla_function(c(key = if (nrow(tables$leases)) pipe_client(tables$leases$pipe[[1L]]) else ".none")),
      epoch = tla_function(c(key = h$epoch), as.character),
      pins = tla_set(pinned), read_holds = tla_set(read_holds), upload_holds = tla_function(uploads),
      conn = tla_function(connected, function(x) if (x) "TRUE" else "FALSE"),
      held_epoch = tla_function(h$held, as.character), result = tla_function(h$result),
      want = tla_function(h$want), delivered = tla_function(h$delivered)
    )
    list(tables = tables, projection = as.list(fields),
         tla = paste0("[", paste(paste(names(fields), "|->", fields), collapse = ", "), "]"))
  }
  record <- function(action, observe = TRUE) {
    h$trace[[length(h$trace) + 1L]] <- list(action = action, state = if (observe) snapshot() else NULL)
  }
  call <- function(c, verb, params = list(), body = NULL, raw_reply = FALSE) {
    response <- tryCatch(tarshare:::tarshare_store_call(h$stores[[c]], verb, params, body, raw_reply), error = identity)
    h$receipts[[length(h$receipts) + 1L]] <- list(client = c, verb = verb, params = params,
      body_bytes = length(body),
      response = if (inherits(response, "error")) NULL else if (is.raw(response))
        list(bytes = length(response), sha256 = digest::digest(response, algo = "sha256", serialize = FALSE)) else response,
      error = if (inherits(response, "error")) conditionMessage(response) else NULL)
    if (!inherits(response, "error")) {
      if (verb == "claim" && identical(response$state, "leased")) {
        pipe <- DBI::dbGetQuery(server$con, "SELECT pipe::VARCHAR AS pipe FROM leases WHERE key = 'key'")$pipe[[1L]]
        h$pipes[[pipe]] <- c
      }
      if (verb == "claim" && identical(response$state, "published")) {
        pipes <- DBI::dbGetQuery(server$con, "SELECT DISTINCT pipe::VARCHAR AS pipe FROM holds WHERE kind = 'read'")$pipe
        unknown <- setdiff(pipes, names(h$pipes))
        if (length(unknown) == 1L) h$pipes[[unknown]] <- c
      }
    }
    response
  }
  claim <- function(c, expected) {
    answer <- call(c, "claim", list(key = "key", owner = "team", format = "rds", parent_key = NULL))
    if (inherits(answer, "error")) stop(answer)
    if (!identical(answer$state, expected)) stop("Claim ", c, " expected ", expected, "; received ", answer$state)
    if (answer$state == "leased") h$held[[c]] <- as.numeric(answer$epoch)
    if (answer$state == "published") h$want[[c]] <- map_object(answer$artifact_id)
    record(paste0("Claim(", q(c), ")"))
    answer
  }
  compute <- function(c, number) {
    packed <- tarshare:::tarshare_pack_rds(list(value = number), inline_max_bytes = 0L)
    file.copy(packed$file_path, file.path(folder, paste0("obj", number, ".rds")), overwrite = TRUE)
    h$objects[[packed$artifact_id]] <- paste0("obj", number)
    h$result[[c]] <- paste0("obj", number)
    record(paste0("Compute(", q(c), ")"))
    packed
  }
  upload <- function(c, packed) {
    bytes <- readBin(packed$file_path, "raw", n = packed$size_bytes)
    answer <- call(c, "put_chunk", list(artifact_id = packed$artifact_id, seq = 0L), body = bytes)
    if (inherits(answer, "error")) stop(answer)
    record(paste0("Upload(", q(c), ")"))
    answer <- call(c, "put_commit", list(artifact_id = packed$artifact_id, format = "rds"))
    if (inherits(answer, "error")) stop(answer)
    record(paste0("PutEnd(", q(c), ")"))
  }
  publish <- function(c, packed, epoch = h$held[[c]]) {
    answer <- call(c, "publish", list(key = "key", epoch = epoch, format = "rds",
      artifact_id = packed$artifact_id, result_inline = NULL, size_bytes = packed$size_bytes, owner = "team"))
    if (inherits(answer, "error") && !inherits(answer, "tarshare_epoch_lost")) stop(answer)
    if (inherits(answer, "tarshare_epoch_lost")) h$held[[c]] <- 0 else {
      h$held[[c]] <- 0
      if (isTRUE(answer$won)) h$delivered[[c]] <- h$result[[c]] else h$want[[c]] <- map_object(answer$artifact_id)
    }
    record(paste0("Publish(", q(c), ")"))
    answer
  }
  collect <- function() {
    tarshare_collect(h$stores$c1, max_bytes = 0)
    record("GCIndex", observe = FALSE)
    record("GCSweep")
  }
  run_schedule <- function() {
    claim("c1", "leased")
    if (scenario == "read-hold") claim("c2", "busy")
    first <- compute("c1", 1L)
    on.exit(unlink(first$file_path), add = TRUE)
    upload("c1", first)
    if (scenario == "upload-hold") {
      collect()
      if (mutant == "ignore-upload-holds") return(NULL)
    }
    if (scenario == "stale-publish") {
      old_epoch <- h$held[["c1"]]
      tarshare_disconnect(h$stores$c1)
      deadline <- proc.time()[["elapsed"]] + 5
      repeat {
        n <- DBI::dbGetQuery(server$con, "SELECT (SELECT count(*) FROM leases) + (SELECT count(*) FROM holds) AS n")$n
        if (n == 0 || proc.time()[["elapsed"]] >= deadline) break
        Sys.sleep(0.01)
      }
      stopifnot(n == 0)
      record('Blip("c1")')
      h$stores$c1 <- tarshare_connect(server, mirror = file.path(folder, "c1-reconnected"), owner = "team")
      record('Reconnect("c1")')
      claim("c2", "leased")
      rejected <- publish("c1", first, old_epoch)
      if (mutant == "unfenced-publish") return(NULL)
      if (!inherits(rejected, "tarshare_epoch_lost")) stop("Stale publisher did not receive epoch rejection.")
      second <- compute("c2", 2L)
      on.exit(unlink(second$file_path), add = TRUE)
      upload("c2", second)
      publish("c2", second)
    } else {
      publish("c1", first)
      if (scenario == "read-hold") claim("c2", "published")
      tarshare_release(h$stores$c1, owner = "team")
      record('Release("team")')
      collect()
      if (mutant == "ignore-read-holds") return(NULL)
      if (scenario == "read-hold") {
        bytes <- call("c2", "get_chunk", list(artifact_id = first$artifact_id, offset = 0L, length = first$size_bytes), raw_reply = TRUE)
        if (inherits(bytes, "error")) stop(bytes)
        stopifnot(identical(tarshare:::tarshare_unpack_rds_raw(bytes), list(value = 1L)))
        released <- call("c2", "release_hold", list(artifact_id = first$artifact_id, kind = "read"))
        if (inherits(released, "error")) stop(released)
        h$delivered[["c2"]] <- "obj1"
        record('Fetch("c2")')
        collect()
      }
      if (scenario == "epoch-reuse") claim("c3", "leased")
    }
    NULL
  }
  record("Init")
  driver_error <- tryCatch(run_schedule(), error = function(e) conditionMessage(e))
  jsonlite::write_json(list(scenario = scenario, mutant = mutant, trace = h$trace,
                            receipts = h$receipts, objects = as.list(h$objects), driver_error = driver_error),
                       file.path(folder, "trace.json"), auto_unbox = TRUE, pretty = TRUE, null = "null")
  jsonlite::write_json(h$methods, file.path(folder, "methods.json"), auto_unbox = TRUE, pretty = TRUE)
  matches <- check_trace(folder, h$trace)
  boundary <- NULL
  if (!matches) {
    lo <- 0L
    hi <- length(h$trace)
    while (lo + 1L < hi) {
      mid <- (lo + hi) %/% 2L
      probe <- file.path(folder, paste0("prefix-", mid))
      dir.create(probe, showWarnings = FALSE)
      if (check_trace(probe, h$trace[seq_len(mid)])) lo <- mid else hi <- mid
    }
    boundary <- list(index = hi, action = h$trace[[hi]]$action)
  }
  targets <- c("ignore-read-holds" = "GCSweep", "ignore-upload-holds" = "GCSweep",
               "unfenced-publish" = 'Publish("c1")', "row-local-epochs" = 'Claim("c3")')
  semantic_rejection <- !matches && is.null(driver_error) && !is.null(boundary) &&
    identical(boundary$action, unname(targets[mutant])) && boundary$index == length(h$trace)
  result <- list(scenario = scenario, mutant = mutant, folder = basename(folder), conforms = matches && is.null(driver_error),
                 model_matches = matches, first_rejected = boundary, driver_error = driver_error,
                 observations = length(h$trace), mutation_rejected = semantic_rejection)
  jsonlite::write_json(result, file.path(folder, "result.json"), auto_unbox = TRUE, pretty = TRUE, null = "null")
  cat(scenario, mutant, if (result$conforms) "CONFORMS" else "REJECTED",
      if (!is.null(boundary)) paste("at", boundary$index, boundary$action) else "", "\n")
  result
}

source_files <- c(file.path(root, "DESCRIPTION"), list.files(file.path(root, "R"), full.names = TRUE),
                  file.path(root, "design/spec/Tarshare.tla"), file.path(root, "design/conformance/check.R"),
                  file.path(root, "design/conformance/check-oracle.R"))
hashes <- vapply(source_files, digest::digest, "", algo = "sha256", file = TRUE)
results <- lapply(selected, run_case)
manifest <- list(revision = system2("git", c("-C", shQuote(root), "rev-parse", "HEAD"), stdout = TRUE),
  sources = as.list(setNames(hashes, substring(source_files, nchar(root) + 2L))),
  r = R.version.string, packages = lapply(c("tarshare", "Rducknng", "duckdb"), function(p) list(name = p, version = as.character(packageVersion(p)), path = find.package(p))),
  checked_definitions = checked_definitions,
  tarshare_runtime_sha256 = digest::digest(system.file("R", "tarshare.rdb", package = "tarshare"), algo = "sha256", file = TRUE),
  duckdb_runtime_sha256 = digest::digest(getLoadedDLLs()[["duckdb"]][["path"]], algo = "sha256", file = TRUE),
  ducknng_runtime_sha256 = digest::digest(system.file("ducknng_extension", "build", "ducknng.duckdb_extension", package = "Rducknng", mustWork = TRUE), algo = "sha256", file = TRUE),
  tla2tools_sha256 = digest::digest(jar, algo = "sha256", file = TRUE), results = results,
  expectation_met = if (mutant == "none") all(vapply(results, `[[`, logical(1), "conforms")) else
    all(vapply(results, `[[`, logical(1), "mutation_rejected")))
stopifnot(identical(hashes, vapply(source_files, digest::digest, "", algo = "sha256", file = TRUE)),
          identical(checked_definitions, check_loaded_source()))
jsonlite::write_json(manifest, file.path(out, paste0("manifest-", mutant, ".json")), auto_unbox = TRUE, pretty = TRUE, null = "null")
if (!manifest$expectation_met) quit(status = 1L)
