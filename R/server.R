#' Serve a tarshare v2 store over NNG
#'
#' Starts a store in this R process backed by a lightweight DuckDB control plane
#' and a content-addressed object store (`ducknng_obj_*`) for large artifacts
#' and `format = "file"` bundles. Small results (`<= inline_max_bytes`, default
#' 256 KiB) are stored inline in the control plane for single-round-trip hits.
#'
#' Every protocol verb executes atomically as a registered `ducknng` SQL method,
#' so the server runs no R code while handling requests. Leases and read/upload
#' holds belong to the client's NNG connection (`pipe_id`) and carry a strictly
#' monotonic `epoch`; closing or dropping a connection immediately releases its
#' leases, bumps epochs to fence stale workers, and releases holds.
#'
#' @param path Directory for the persistent DuckDB control plane and default
#'   local blob store, or `NULL` for an in-memory control plane with a temporary
#'   blob directory removed on [tarshare_stop()].
#' @param url Listen URL: `tcp://`, `tls+tcp://`, `ipc://` or `inproc://`.
#'   Non-loopback `tcp://` requires `tls` or `insecure = TRUE`.
#' @param obj_root Optional object-store root URI for large blobs (a local
#'   directory path or `s3://bucket/prefix`). Defaults to `<path>/blobs`.
#' @param obj_options Optional named list of `ducknng_obj_register()` options
#'   when `obj_root` is an `s3://` URI (`endpoint`, `region`, `access_key`,
#'   `secret_key`, `session_token`, `path_style`, `tls_config_id`).
#' @param tls Optional TLS/mTLS configuration list: `cert_key` (PEM with server
#'   cert + key), optional `password`, optional `ca` (enables mutual TLS), and
#'   optional `peers` (character vector of allowed verified peer identities).
#' @param insecure Allow plain `tcp://` off loopback.
#' @param inline_max_bytes Maximum byte size stored inline in the control plane
#'   (default `262144L` = 256 KiB).
#' @param collect_every Seconds between automatic background GC sweeps, or
#'   `Inf` to disable periodic sweeps (default `3600`).
#' @param wait Block the R process while serving (default `FALSE`).
#' @return A `tarshare_server` object; pass to [tarshare_stop()] to shut down.
#' @export
tarshare_serve <- function(path = NULL,
                           url = "tcp://127.0.0.1:0",
                           obj_root = NULL,
                           obj_options = NULL,
                           tls = NULL,
                           insecure = FALSE,
                           inline_max_bytes = TARSHARE_INLINE_MAX,
                           collect_every = 3600,
                           wait = FALSE) {
  tarshare_string(url, "url")
  tarshare_flag(insecure, "insecure")
  tarshare_flag(wait, "wait")
  tarshare_seconds(collect_every, "collect_every", positive = TRUE, allow_inf = TRUE)
  inline_max_bytes <- tarshare_count(inline_max_bytes, "inline_max_bytes", min = 0L)
  tarshare_url_check(url, tls, insecure)

  dbdir <- ":memory:"
  temp_blobs <- NULL
  if (!is.null(path)) {
    tarshare_string(path, "path")
    tarshare_mkdir(path)
    path <- normalizePath(path, winslash = "/")
    dbdir <- file.path(path, "tarshare.duckdb")
  }
  if (is.null(obj_root)) {
    if (!is.null(path)) {
      obj_root <- file.path(path, "blobs")
      tarshare_mkdir(obj_root)
    } else {
      temp_blobs <- tempfile("tarshare-blobs-")
      tarshare_mkdir(temp_blobs)
      obj_root <- normalizePath(temp_blobs, winslash = "/")
    }
  } else {
    tarshare_string(obj_root, "obj_root")
    if (!grepl("^s3://", obj_root, ignore.case = TRUE)) {
      tarshare_mkdir(obj_root)
      obj_root <- normalizePath(obj_root, winslash = "/")
    }
  }

  con <- Rducknng::rducknng_connect()
  service <- paste0("tarshare-", tarshare_rand_hex(8L))
  obj_store_name <- paste0("ts_blobs_", tarshare_rand_hex(4L))
  instance_token <- tarshare_rand_hex(16L)
  obj_is_s3 <- grepl("^s3://", obj_root, ignore.case = TRUE)
  instance_file <- NULL
  if (!obj_is_s3) {
    instance_file <- file.path(obj_root, ".tarshare-instance")
    writeLines(instance_token, instance_file)
  }
  server <- structure(
    list(
      con = con,
      url = url,
      path = path,
      obj_root = obj_root,
      obj_is_s3 = obj_is_s3,
      obj_store_name = obj_store_name,
      instance_token = instance_token,
      instance_file = instance_file,
      temp_blobs = temp_blobs,
      inline_max_bytes = inline_max_bytes,
      service = service
    ),
    class = "tarshare_server"
  )
  ok <- FALSE
  on.exit(if (!ok) tarshare_stop(server), add = TRUE)

  tarshare_server_sql(
    con,
    "INSTALL json", "LOAD json",
    sprintf("ATTACH %s AS store", DBI::dbQuoteString(con, dbdir)),
    "USE store"
  )
  tarshare_server_schema(con)

  # Register server object store for large CAS blobs & GC physical deletion
  opts_json <- if (is.null(obj_options)) {
    NULL
  } else {
    as.character(jsonlite::toJSON(obj_options, auto_unbox = TRUE))
  }
  if (is.null(opts_json)) {
    DBI::dbGetQuery(con, "SELECT ducknng_obj_register(?, ?)", params = list(obj_store_name, obj_root))
  } else {
    DBI::dbGetQuery(con, "SELECT ducknng_obj_register(?, ?, ?)", params = list(obj_store_name, obj_root, opts_json))
  }

  tls_id <- if (is.null(tls)) 0 else tarshare_tls_config(con, tls, server = TRUE)
  tarshare_server_sql(con, "SELECT ducknng_unregister_family('query')")

  verbs <- tarshare_server_verbs(
    service = service,
    obj_store_name = obj_store_name,
    obj_root = obj_root,
    obj_is_s3 = server$obj_is_s3,
    inline_max_bytes = inline_max_bytes,
    instance_token = instance_token
  )
  for (vname in names(verbs$methods)) {
    DBI::dbGetQuery(
      con,
      "SELECT ducknng_register_sql_method(?, ?, '{}')",
      params = list(paste0("ts_", vname), verbs$methods[[vname]])
    )
  }

  # Allow 4 MiB chunks + JSON envelope overhead on relay verbs
  frame <- TARSHARE_CHUNK_BYTES + 262144L
  tarshare_server_sql(
    con,
    sprintf("SELECT ducknng_set_method_limits('ts_put_chunk', %.0f, 0)", frame),
    sprintf("SELECT ducknng_set_method_limits('ts_get_chunk', 0, %.0f)", frame),
    sprintf("SELECT ducknng_set_method_limits('ts_cas_put_chunk', %.0f, 0)", frame),
    sprintf("SELECT ducknng_set_method_limits('ts_cas_get_chunk', 0, %.0f)", frame),
    sprintf("SELECT ducknng_set_method_limits('ts_publish', %.0f, %.0f)", frame, frame),
    sprintf("SELECT ducknng_set_method_limits('ts_step_commit', %.0f, %.0f)", frame, frame),
    sprintf("SELECT ducknng_set_method_limits('ts_step_wait_signal', %.0f, %.0f)", frame, frame),
    sprintf("SELECT ducknng_set_method_limits('ts_claim', 0, %.0f)", frame),
    sprintf("SELECT ducknng_set_method_limits('ts_await', 0, %.0f)", frame)
  )

  started <- DBI::dbGetQuery(
    con,
    sprintf(
      "SELECT ducknng_start_server(?, ?, 1, %.0f, 300000, %s::UBIGINT) AS ok",
      frame, format(tls_id, scientific = FALSE)
    ),
    params = list(service, url)
  )$ok
  if (!isTRUE(started)) tarshare_storage_error("The tarshare listener did not start.")

  server$url <- DBI::dbGetQuery(
    con,
    "SELECT listen FROM ducknng_list_servers() WHERE name = ?",
    params = list(service)
  )$listen[[1L]]

  DBI::dbGetQuery(
    con,
    "SELECT ducknng_register_pipe_close_hook(?, 'release', ?)",
    params = list(service, verbs$pipe_close)
  )

  # Always register wake_timers so suspended timers wake even when auto-GC is disabled.
  DBI::dbGetQuery(
    con,
    "SELECT ducknng_register_timer_hook(?, 'wake_timers', ?, 1000::UBIGINT)",
    params = list(service, verbs$wake_timers)
  )

  if (is.finite(collect_every)) {
    DBI::dbGetQuery(
      con,
      sprintf(
        "SELECT ducknng_register_timer_hook(?, 'gc_sweep', ?, %.0f::UBIGINT)",
        collect_every * 1000
      ),
      params = list(service, verbs$auto_gc)
    )
  }

  ok <- TRUE
  if (wait) repeat Sys.sleep(3600)
  server
}

#' Stop a served tarshare store
#'
#' @param server A [tarshare_serve()] result, or a directory path used with
#'   [tarshare_connect()]. Stopping a directory coordinator disconnects all its
#'   clients. The next directory connection starts a new coordinator.
#' @param timeout Maximum seconds to wait for a directory coordinator to stop.
#' @return `NULL`, invisibly.
#' @export
tarshare_stop <- function(server, timeout = 30) {
  tarshare_seconds(timeout, "timeout", positive = TRUE)
  if (is.character(server)) {
    tarshare_string(server, "server")
    return(tarshare_local_stop(server, timeout))
  }
  if (!inherits(server, "tarshare_server")) {
    stop("server must be a tarshare_serve() result or local directory path.", call. = FALSE)
  }
  con <- server$con
  if (!is.null(con) && DBI::dbIsValid(con)) {
    try(DBI::dbGetQuery(con, "SELECT ducknng_stop_server(?)", params = list(server$service)), silent = TRUE)
    try(DBI::dbGetQuery(con, "SELECT ducknng_obj_unregister(?)", params = list(server$obj_store_name)), silent = TRUE)
    attached <- tryCatch(
      DBI::dbGetQuery(con, "SELECT database_name FROM duckdb_databases()")$database_name,
      error = function(e) character()
    )
    try(DBI::dbExecute(con, "USE memory"), silent = TRUE)
    if ("store" %in% attached) {
      try(DBI::dbExecute(con, "DETACH store"), silent = TRUE)
    }
  }
  if (!is.null(server$instance_file) && file.exists(server$instance_file)) {
    unlink(server$instance_file)
  }
  if (!is.null(server$temp_blobs) && dir.exists(server$temp_blobs)) {
    unlink(server$temp_blobs, recursive = TRUE)
  }
  invisible(NULL)
}

#' @export
print.tarshare_server <- function(x, ...) {
  cat("<tarshare_server> ", x$url, " (blobs: ", x$obj_root, ")\n", sep = "")
  invisible(x)
}

tarshare_server_sql <- function(con, ...) {
  for (statement in c(...)) {
    tryCatch(DBI::dbExecute(con, statement), error = function(error) {
      msg <- conditionMessage(error)
      if (grepl("Could not set lock on file", msg, fixed = TRUE)) {
        tarshare_storage_error(
          paste0("The store database is open in another process; ",
                 "connect to its served URL or use tarshare_connect(path) to share across processes: ", msg),
          parent = error
        )
      }
      tarshare_storage_error(paste0("Store setup failed at '", statement, "': ", msg), parent = error)
    })
  }
}

tarshare_server_schema <- function(con) {
  tarshare_server_sql(
    con,
    "CREATE TABLE IF NOT EXISTS runs (
       key VARCHAR PRIMARY KEY,
       state VARCHAR NOT NULL,
       epoch BIGINT NOT NULL DEFAULT 0,
       artifact_id VARCHAR,
       format VARCHAR NOT NULL DEFAULT 'rds',
       result_inline VARCHAR,
       handler VARCHAR,
       payload_inline VARCHAR,
       parent_key VARCHAR,
       wake_at_ms BIGINT,
       wait_signal VARCHAR,
       error_msg VARCHAR,
       size_bytes BIGINT NOT NULL DEFAULT 0,
       created_ms BIGINT NOT NULL,
       updated_ms BIGINT NOT NULL,
       last_access_ms BIGINT NOT NULL
     )",
    "CREATE TABLE IF NOT EXISTS events (
       key VARCHAR NOT NULL,
       seq INTEGER NOT NULL,
       name VARCHAR NOT NULL,
       state VARCHAR NOT NULL,
       format VARCHAR NOT NULL DEFAULT 'rds',
       artifact_id VARCHAR,
       value_inline VARCHAR,
       attempts INTEGER NOT NULL DEFAULT 0,
       error_msg VARCHAR,
       updated_ms BIGINT NOT NULL,
       PRIMARY KEY (key, seq)
     )",
    "CREATE TABLE IF NOT EXISTS signals (
       key VARCHAR NOT NULL,
       name VARCHAR NOT NULL,
       seq BIGINT NOT NULL,
       payload_inline VARCHAR,
       artifact_id VARCHAR,
       consumed BOOLEAN NOT NULL DEFAULT FALSE,
       created_ms BIGINT NOT NULL,
       PRIMARY KEY (key, name, seq)
     )",
    "CREATE TABLE IF NOT EXISTS pins (
       owner VARCHAR NOT NULL,
       key VARCHAR NOT NULL,
       created_ms BIGINT NOT NULL,
       PRIMARY KEY (owner, key)
     )",
    "CREATE TABLE IF NOT EXISTS artifacts (
       id VARCHAR PRIMARY KEY,
       obj_key VARCHAR NOT NULL,
       size_bytes BIGINT NOT NULL,
       format VARCHAR NOT NULL,
       created_ms BIGINT NOT NULL
     )",
    "CREATE TABLE IF NOT EXISTS cas_objects (
       key VARCHAR PRIMARY KEY,
       obj_key VARCHAR NOT NULL,
       size_bytes BIGINT NOT NULL,
       created_ms BIGINT NOT NULL
     )",
    # Live connection state resets cleanly on server startup:
    # drop leases/holds/staged and move any interrupted 'running' runs back to 'runnable' with bumped epoch.
    "CREATE OR REPLACE TABLE leases (
       key VARCHAR PRIMARY KEY,
       pipe UBIGINT NOT NULL,
       epoch BIGINT NOT NULL,
       acquired_ms BIGINT NOT NULL
     )",
    "CREATE OR REPLACE TABLE holds (
       pipe UBIGINT NOT NULL,
       artifact_id VARCHAR NOT NULL,
       kind VARCHAR NOT NULL,
       created_ms BIGINT NOT NULL,
       PRIMARY KEY (pipe, artifact_id, kind)
     )",
    "CREATE OR REPLACE TABLE staged (
       pipe UBIGINT NOT NULL,
       artifact_id VARCHAR NOT NULL,
       seq INTEGER NOT NULL,
       bytes BLOB NOT NULL,
       PRIMARY KEY (pipe, artifact_id, seq)
     )",
    "CREATE OR REPLACE TABLE cas_staged (
       pipe UBIGINT NOT NULL,
       key VARCHAR NOT NULL,
       seq INTEGER NOT NULL,
       bytes BLOB NOT NULL,
       PRIMARY KEY (pipe, key, seq)
     )"
  )
  sequence <- DBI::dbGetQuery(con, "
    SELECT sequence_name FROM duckdb_sequences()
    WHERE database_name = current_database() AND schema_name = current_schema()
      AND sequence_name = 'fencing_epochs'
  ")
  if (nrow(sequence) == 0L) {
    create <- DBI::dbGetQuery(con, "
      SELECT 'CREATE SEQUENCE IF NOT EXISTS fencing_epochs START ' ||
             CAST(COALESCE(MAX(epoch), 0) + 1 AS VARCHAR) ||
             ' MAXVALUE 9007199254740991 NO CYCLE' AS sql
      FROM runs
    ")$sql[[1L]]
    tarshare_server_sql(con, create)
  }
  tarshare_server_sql(con,
    "UPDATE runs SET state = 'runnable', epoch = nextval('fencing_epochs') WHERE state = 'running'"
  )
  invisible(NULL)
}

tarshare_tls_config <- function(con, tls, server) {
  allowed <- if (server) c("cert_key", "ca", "password", "peers") else c("cert_key", "ca", "password")
  if (!is.list(tls) || is.null(names(tls)) || !all(names(tls) %in% allowed)) {
    stop("tls must be a named list with ", paste(allowed, collapse = ", "), ".", call. = FALSE)
  }
  if (server && is.null(tls$cert_key)) stop("A TLS server needs tls$cert_key.", call. = FALSE)
  if (!server && is.null(tls$ca)) stop("A TLS client needs tls$ca.", call. = FALSE)
  if (!is.null(tls$peers)) {
    if (is.null(tls$ca)) stop("tls$peers requires tls$ca for mutual TLS.", call. = FALSE)
    if (!is.character(tls$peers) || anyNA(tls$peers) || any(!nzchar(tls$peers))) {
      stop("tls$peers must be a character vector of nonempty peer identities.", call. = FALSE)
    }
  }
  paths <- unlist(tls[intersect(names(tls), c("cert_key", "ca"))], use.names = FALSE)
  if (any(!file.exists(paths))) stop("TLS files must exist.", call. = FALSE)
  auth_mode <- if (server && !is.null(tls$ca)) 2L else 0L
  id <- DBI::dbGetQuery(
    con,
    "SELECT ducknng_tls_config_from_files(?, ?, ?, ?) AS id",
    params = list(
      if (is.null(tls$cert_key)) "" else normalizePath(tls$cert_key),
      if (is.null(tls$ca)) "" else normalizePath(tls$ca),
      if (is.null(tls$password)) "" else tls$password,
      auth_mode
    )
  )$id
  if (server && !is.null(tls$peers)) {
    peers_json <- as.character(jsonlite::toJSON(as.character(tls$peers), auto_unbox = FALSE))
    ok <- DBI::dbGetQuery(
      con,
      sprintf("SELECT ducknng_set_tls_peer_allowlist(%s::UBIGINT, ?) AS ok",
              format(id, scientific = FALSE)),
      params = list(peers_json)
    )$ok
    if (!isTRUE(ok)) tarshare_storage_error("Could not configure TLS peer allowlist.")
  }
  id
}

tarshare_url_check <- function(url, tls, insecure) {
  scheme <- sub("://.*$", "", url)
  if (!scheme %in% c("tcp", "tls+tcp", "ipc", "inproc")) {
    stop("url must use tcp://, tls+tcp://, ipc:// or inproc://.", call. = FALSE)
  }
  if (identical(scheme, "tls+tcp") && is.null(tls)) {
    stop("A tls+tcp:// URL needs tls.", call. = FALSE)
  }
  if (identical(scheme, "tcp")) {
    host <- sub("^tcp://(\\[[^]]*\\]|[^:/]*).*$", "\\1", url)
    if (!host %in% c("127.0.0.1", "localhost", "[::1]") && !insecure) {
      stop("A tcp:// URL off loopback requires tls+tcp:// or insecure = TRUE.", call. = FALSE)
    }
  }
  invisible(url)
}

# Transactional coordinator methods exposed over ducknng.
tarshare_server_verbs <- function(service, obj_store_name, obj_root, obj_is_s3, inline_max_bytes,
                                  instance_token) {
  pipe <- "(SELECT pipe_id FROM ducknng_request_subject())"
  live <- sprintf("(SELECT pipe_id FROM ducknng_list_pipes('%s'))", service)
  now_ms <- "CAST(epoch_ms(current_timestamp) AS BIGINT)"
  osn <- gsub("'", "''", obj_store_name, fixed = TRUE)
  oroot_q <- gsub("'", "''", obj_root, fixed = TRUE)
  tok_q <- gsub("'", "''", instance_token, fixed = TRUE)

  fill <- function(sql) {
    sql <- paste("USE store;", sql)
    sql <- gsub("{pipe}", pipe, sql, fixed = TRUE)
    sql <- gsub("{live}", live, sql, fixed = TRUE)
    sql <- gsub("{now}", now_ms, sql, fixed = TRUE)
    sql <- gsub("{obj}", osn, sql, fixed = TRUE)
    sql <- gsub("{obj_root}", oroot_q, sql, fixed = TRUE)
    sql <- gsub("{inst_tok}", tok_q, sql, fixed = TRUE)
    sql <- gsub("{inline_max}", as.character(as.integer(inline_max_bytes)), sql, fixed = TRUE)
    sql <- gsub("{obj_is_s3}", if (obj_is_s3) "true" else "false", sql, fixed = TRUE)
    gsub("@([a-z_]+)", "((\\$1::JSON)->>'\\1')", sql)
  }

  # Wake expired sleeping runs atomically before claim/status/poll.
  wake_sql <- "
    UPDATE runs SET state = 'runnable', wake_at_ms = NULL, updated_ms = {now}
      WHERE state = 'suspended' AND wake_at_ms IS NOT NULL AND wake_at_ms <= {now};
  "

  # Artifact references protected from physical collection.
  ref_artifacts <- "
    SELECT artifact_id FROM runs WHERE artifact_id IS NOT NULL
    UNION SELECT artifact_id FROM events WHERE artifact_id IS NOT NULL
    UNION SELECT artifact_id FROM signals WHERE artifact_id IS NOT NULL
    UNION SELECT artifact_id FROM holds
    UNION SELECT artifact_id FROM staged
  "

  methods <- list(
    info = "
      SELECT to_json({
        protocol: 'tarshare.v2',
        inline_max_bytes: {inline_max},
        obj_root: '{obj_root}',
        obj_is_s3: {obj_is_s3},
        instance_token: '{inst_tok}'
      });
    ",

    # CLAIM key format owner parent_key (single-flight lease; re-entrant claim -> busy)
    claim = paste(wake_sql, "
      INSERT INTO runs (key, state, epoch, format, parent_key, created_ms, updated_ms, last_access_ms)
        SELECT @key, 'runnable', 0, COALESCE(@format, 'rds'), NULLIF(@parent_key, ''), {now}, {now}, {now}
        WHERE NOT EXISTS (SELECT 1 FROM runs WHERE key = @key)
        ON CONFLICT DO NOTHING;

      -- Touch access timestamp and pin + read_hold on hit
      UPDATE runs SET last_access_ms = {now} WHERE key = @key AND state = 'published';
      INSERT INTO pins (owner, key, created_ms)
        SELECT @owner, @key, {now}
        WHERE @owner IS NOT NULL AND @owner <> ''
          AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published')
        ON CONFLICT DO NOTHING;
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, r.artifact_id, 'read', {now}
        FROM runs r
        WHERE r.key = @key AND r.state = 'published' AND r.artifact_id IS NOT NULL AND r.result_inline IS NULL
        ON CONFLICT DO NOTHING;

      -- Record whether this call actually acquires a fresh lease (re-entrant same-pipe claim returns busy)
      CREATE TEMP TABLE IF NOT EXISTS _cl_won (won BOOLEAN);
      DELETE FROM _cl_won;
      INSERT INTO _cl_won
        SELECT EXISTS (
          SELECT 1 FROM runs WHERE key = @key AND state = 'runnable'
            AND NOT EXISTS (SELECT 1 FROM leases WHERE key = @key)
        );

      -- Acquire a fresh fencing token if runnable and unleased
      UPDATE runs SET state = 'running', epoch = nextval('fencing_epochs'), updated_ms = {now}
        WHERE key = @key AND state = 'runnable'
          AND NOT EXISTS (SELECT 1 FROM leases WHERE key = @key);
      INSERT INTO leases (key, pipe, epoch, acquired_ms)
        SELECT key, {pipe}, epoch, {now}
        FROM runs
        WHERE key = @key AND state = 'running'
          AND NOT EXISTS (SELECT 1 FROM leases WHERE key = @key)
        ON CONFLICT DO NOTHING;

      SELECT to_json({
        state: CASE
          WHEN r.state = 'published' THEN 'published'
          WHEN r.state = 'cancelled' THEN 'cancelled'
          WHEN r.state = 'failed' THEN 'failed'
          WHEN r.state = 'running' AND l.pipe = {pipe} AND (SELECT won FROM _cl_won LIMIT 1) THEN 'leased'
          WHEN r.state = 'suspended' THEN 'suspended'
          ELSE 'busy'
        END,
        epoch: r.epoch,
        artifact_id: r.artifact_id,
        format: r.format,
        result_inline: r.result_inline,
        size_bytes: r.size_bytes,
        wake_at_ms: r.wake_at_ms,
        wait_signal: r.wait_signal,
        error_msg: r.error_msg
      })
      FROM runs r LEFT JOIN leases l ON l.key = r.key
      WHERE r.key = @key;
    "),

    # SUBMIT a runnable worker job (handler + serialized payload_inline)
    submit = "
      INSERT INTO runs (key, state, epoch, format, handler, payload_inline, parent_key, created_ms, updated_ms, last_access_ms)
        SELECT @key, 'runnable', 0, COALESCE(@format, 'rds'), @handler, @payload_inline,
               NULLIF(@parent_key, ''), {now}, {now}, {now}
        WHERE NOT EXISTS (SELECT 1 FROM runs WHERE key = @key)
        ON CONFLICT DO NOTHING;
      SELECT to_json({
        key: key, state: state, epoch: epoch, format: format,
        artifact_id: artifact_id, result_inline: result_inline, error_msg: error_msg
      }) FROM runs WHERE key = @key;
    ",

    # WORKER_NEXT: claim oldest runnable job matching registered handlers list
    worker_next = paste(wake_sql, "
      CREATE TEMP TABLE IF NOT EXISTS _wn_pick (k VARCHAR);
      DELETE FROM _wn_pick;
      INSERT INTO _wn_pick
        SELECT r.key FROM runs r
        WHERE r.state = 'runnable'
          AND r.handler IS NOT NULL
          AND list_contains(CAST(json_extract($1, '$.handlers') AS VARCHAR[]), r.handler)
          AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.key = r.key)
        ORDER BY r.created_ms ASC, r.key ASC
        LIMIT 1;

      UPDATE runs SET state = 'running', epoch = nextval('fencing_epochs'), updated_ms = {now}
        WHERE key IN (SELECT k FROM _wn_pick) AND state = 'runnable';
      INSERT INTO leases (key, pipe, epoch, acquired_ms)
        SELECT r.key, {pipe}, r.epoch, {now}
        FROM runs r WHERE r.key IN (SELECT k FROM _wn_pick) AND r.state = 'running'
        ON CONFLICT DO NOTHING;

      SELECT COALESCE(
        (SELECT to_json({
          found: true, key: r.key, epoch: r.epoch, handler: r.handler,
          format: r.format, payload_inline: r.payload_inline
        }) FROM runs r JOIN leases l ON l.key = r.key
        WHERE r.key IN (SELECT k FROM _wn_pick) AND l.pipe = {pipe} LIMIT 1),
        to_json({found: false})
      );
    "),

    # AWAIT key owner hold (never takes a lease; takes pin + read_hold on published when hold = true)
    await = paste(wake_sql, "
      UPDATE runs SET last_access_ms = {now} WHERE key = @key AND state = 'published'
        AND COALESCE(CAST(@hold AS BOOLEAN), TRUE);
      INSERT INTO pins (owner, key, created_ms)
        SELECT @owner, @key, {now}
        WHERE @owner IS NOT NULL AND @owner <> ''
          AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published')
        ON CONFLICT DO NOTHING;
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, r.artifact_id, 'read', {now}
        FROM runs r
        WHERE COALESCE(CAST(@hold AS BOOLEAN), TRUE)
          AND r.key = @key AND r.state = 'published' AND r.artifact_id IS NOT NULL AND r.result_inline IS NULL
        ON CONFLICT DO NOTHING;

      SELECT COALESCE(
        (SELECT to_json({
          exists: true, state: state, epoch: epoch, artifact_id: artifact_id,
          format: format, result_inline: result_inline, size_bytes: size_bytes,
          wake_at_ms: wake_at_ms, wait_signal: wait_signal, error_msg: error_msg
        }) FROM runs WHERE key = @key),
        to_json({exists: false, state: 'empty'})
      );
    "),

    # STEP_BEGIN key seq name epoch (records 'started' intent or replays 'completed', detects mismatch)
    step_begin = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      SELECT error('tarshare_replay_mismatch: Step ' || @seq || ' expected ' || e.name || ' but got ' || @name)
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.name <> @name;

      INSERT INTO events (key, seq, name, state, format, attempts, updated_ms)
        VALUES (@key, CAST(@seq AS INTEGER), @name, 'started', COALESCE(@format, 'rds'), 1, {now})
        ON CONFLICT (key, seq) DO UPDATE
          SET attempts = CASE WHEN events.state = 'started' THEN events.attempts + 1 ELSE events.attempts END,
              updated_ms = EXCLUDED.updated_ms;

      -- Hold step artifact for replay read if external
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, e.artifact_id, 'read', {now}
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER)
          AND e.state = 'completed' AND e.artifact_id IS NOT NULL AND e.value_inline IS NULL
        ON CONFLICT DO NOTHING;

      SELECT to_json({
        state: e.state, name: e.name, format: e.format,
        artifact_id: e.artifact_id, value_inline: e.value_inline, attempts: e.attempts
      })
      FROM events e
      WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER);
    ",

    # STEP_COMMIT key seq name epoch format artifact_id value_inline (fenced strictly on epoch!)
    step_commit = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      SELECT error('tarshare_storage_error: Step artifact not committed: ' || @artifact_id)
        WHERE (@value_inline IS NULL OR @value_inline = '')
          AND NOT EXISTS (SELECT 1 FROM artifacts WHERE id = @artifact_id);

      UPDATE events
        SET state = 'completed',
            format = COALESCE(@format, 'rds'),
            artifact_id = NULLIF(@artifact_id, ''),
            value_inline = NULLIF(@value_inline, ''),
            error_msg = NULL,
            updated_ms = {now}
        WHERE key = @key AND seq = CAST(@seq AS INTEGER) AND state <> 'completed';

      DELETE FROM holds WHERE pipe = {pipe} AND artifact_id = @artifact_id AND kind = 'upload';

      SELECT to_json({
        state: state, artifact_id: artifact_id, value_inline: value_inline, format: format
      })
      FROM events WHERE key = @key AND seq = CAST(@seq AS INTEGER);
    ",

    # STEP_SLEEP key seq name epoch sleep_ms (atomic server-clock timer checkpoint + suspend!)
    step_sleep = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      SELECT error('tarshare_replay_mismatch: Step ' || @seq || ' expected ' || e.name || ' but got ' || @name)
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.name <> @name;

      INSERT INTO events (key, seq, name, state, format, value_inline, attempts, updated_ms)
        VALUES (
          @key, CAST(@seq AS INTEGER), @name, 'completed', 'timer',
          CAST({now} + CAST(@sleep_ms AS BIGINT) AS VARCHAR), 1, {now}
        )
        ON CONFLICT (key, seq) DO NOTHING;

      CREATE TEMP TABLE IF NOT EXISTS _slp_t (wake_ms BIGINT, should_suspend BOOLEAN);
      DELETE FROM _slp_t;
      INSERT INTO _slp_t
        SELECT CAST(e.value_inline AS BIGINT), (CAST(e.value_inline AS BIGINT) > {now})
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER);

      DELETE FROM leases
        WHERE key = @key AND pipe = {pipe}
          AND EXISTS (SELECT 1 FROM _slp_t WHERE should_suspend);
      UPDATE runs
        SET state = 'suspended',
            epoch = nextval('fencing_epochs'),
            wake_at_ms = (SELECT wake_ms FROM _slp_t LIMIT 1),
            wait_signal = NULL,
            updated_ms = {now}
        WHERE key = @key
          AND EXISTS (SELECT 1 FROM _slp_t WHERE should_suspend);

      SELECT to_json({
        status: CASE WHEN (SELECT should_suspend FROM _slp_t LIMIT 1) THEN 'suspended' ELSE 'awake' END,
        wake_at_ms: (SELECT wake_ms FROM _slp_t LIMIT 1)
      });
    ",

    # STEP_WAIT_SIGNAL key seq step_name signal_name epoch (atomic consume+commit OR suspend!)
    step_wait_signal = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      SELECT error('tarshare_replay_mismatch: Step ' || @seq || ' expected ' || e.name || ' but got ' || @step_name)
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.name <> @step_name;

      INSERT INTO events (key, seq, name, state, format, attempts, updated_ms)
        VALUES (@key, CAST(@seq AS INTEGER), @step_name, 'started', 'rds', 1, {now})
        ON CONFLICT (key, seq) DO UPDATE
          SET attempts = CASE WHEN events.state = 'started' THEN events.attempts + 1 ELSE events.attempts END,
              updated_ms = EXCLUDED.updated_ms;

      CREATE TEMP TABLE IF NOT EXISTS _ws_pick (s BIGINT, pay VARCHAR, aid VARCHAR);
      DELETE FROM _ws_pick;
      INSERT INTO _ws_pick
        SELECT sig.seq, sig.payload_inline, sig.artifact_id
        FROM signals sig
        WHERE sig.key = @key AND sig.name = @signal_name AND NOT sig.consumed
          AND EXISTS (
            SELECT 1 FROM events e
            WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.state = 'started'
          )
        ORDER BY sig.seq ASC LIMIT 1;

      UPDATE signals SET consumed = TRUE
        WHERE key = @key AND name = @signal_name AND seq IN (SELECT s FROM _ws_pick);

      UPDATE events
        SET state = 'completed',
            format = 'rds',
            artifact_id = (SELECT aid FROM _ws_pick LIMIT 1),
            value_inline = (SELECT pay FROM _ws_pick LIMIT 1),
            error_msg = NULL,
            updated_ms = {now}
        WHERE key = @key AND seq = CAST(@seq AS INTEGER) AND state = 'started'
          AND EXISTS (SELECT 1 FROM _ws_pick);

      -- If still not completed, atomically suspend the run with zero race window!
      DELETE FROM leases
        WHERE key = @key AND pipe = {pipe}
          AND EXISTS (
            SELECT 1 FROM events e
            WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.state <> 'completed'
          );
      UPDATE runs
        SET state = 'suspended',
            epoch = nextval('fencing_epochs'),
            wake_at_ms = NULL,
            wait_signal = @signal_name,
            updated_ms = {now}
        WHERE key = @key
          AND EXISTS (
            SELECT 1 FROM events e
            WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER) AND e.state <> 'completed'
          );

      -- Hold step artifact for read if completed and external
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, e.artifact_id, 'read', {now}
        FROM events e
        WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER)
          AND e.state = 'completed' AND e.artifact_id IS NOT NULL AND e.value_inline IS NULL
        ON CONFLICT DO NOTHING;

      SELECT to_json({
        status: CASE WHEN e.state = 'completed' THEN 'completed' ELSE 'suspended' END,
        artifact_id: e.artifact_id,
        value_inline: e.value_inline
      })
      FROM events e
      WHERE e.key = @key AND e.seq = CAST(@seq AS INTEGER);
    ",

    # SUSPEND key epoch wake_at_ms wait_signal (releases lease, bumps epoch!)
    suspend = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      DELETE FROM leases WHERE key = @key AND pipe = {pipe};
      UPDATE runs
        SET state = 'suspended',
            epoch = nextval('fencing_epochs'),
            wake_at_ms = CASE WHEN NULLIF(@wake_at_ms, '') IS NOT NULL THEN CAST(@wake_at_ms AS BIGINT) ELSE NULL END,
            wait_signal = NULLIF(@wait_signal, ''),
            updated_ms = {now}
        WHERE key = @key;
      SELECT to_json({suspended: true});
    ",

    # SIGNAL key name payload_inline artifact_id (queues signal and wakes matching suspended run)
    signal = "
      INSERT INTO signals (key, name, seq, payload_inline, artifact_id, consumed, created_ms)
        SELECT @key, @name,
               COALESCE((SELECT MAX(seq) + 1 FROM signals WHERE key = @key AND name = @name), 1),
               NULLIF(@payload_inline, ''), NULLIF(@artifact_id, ''), FALSE, {now};
      DELETE FROM holds WHERE pipe = {pipe} AND artifact_id = @artifact_id AND kind = 'upload';
      UPDATE runs
        SET state = 'runnable', wait_signal = NULL, wake_at_ms = NULL, updated_ms = {now}
        WHERE key = @key AND state = 'suspended'
          AND (wait_signal IS NULL OR wait_signal = @name);
      SELECT to_json({ok: true});
    ",

    # ABANDON key epoch (releases the lease and fences its token)
    abandon = "
      UPDATE runs
        SET state = 'runnable', epoch = nextval('fencing_epochs'), updated_ms = {now}
        WHERE key = @key AND state = 'running'
          AND EXISTS (SELECT 1 FROM leases WHERE key = @key AND pipe = {pipe} AND epoch = CAST(@epoch AS BIGINT));
      DELETE FROM leases WHERE key = @key AND pipe = {pipe} AND epoch = CAST(@epoch AS BIGINT);
      DELETE FROM holds WHERE pipe = {pipe} AND kind = 'upload';
      DELETE FROM staged WHERE pipe = {pipe};
      SELECT to_json({ok: true});
    ",

    # CANCEL key cascade (cascades to children; never overwrites 'published')
    cancel = "
      WITH RECURSIVE tree AS (
        SELECT key FROM runs WHERE key = @key
        UNION ALL
        SELECT r.key FROM runs r JOIN tree t ON r.parent_key = t.key
        WHERE COALESCE(CAST(@cascade AS BOOLEAN), TRUE)
      )
      DELETE FROM leases WHERE key IN (
        SELECT key FROM runs WHERE key IN (SELECT key FROM tree)
          AND state IN ('runnable', 'running', 'suspended')
      );
      WITH RECURSIVE tree AS (
        SELECT key FROM runs WHERE key = @key
        UNION ALL
        SELECT r.key FROM runs r JOIN tree t ON r.parent_key = t.key
        WHERE COALESCE(CAST(@cascade AS BOOLEAN), TRUE)
      )
      UPDATE runs
        SET state = 'cancelled', epoch = nextval('fencing_epochs'), wake_at_ms = NULL,
            wait_signal = NULL, updated_ms = {now}
        WHERE key IN (SELECT key FROM tree)
          AND state IN ('runnable', 'running', 'suspended');
      SELECT COALESCE(
        (SELECT to_json({key: key, state: state, epoch: epoch}) FROM runs WHERE key = @key),
        to_json({key: @key, state: 'empty', epoch: 0})
      );
    ",

    # FAIL key epoch error_msg (terminal worker failure, fenced on epoch)
    fail = "
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (
          SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
          WHERE r.key = @key AND r.state = 'running'
            AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
        );
      DELETE FROM leases WHERE key = @key AND pipe = {pipe};
      DELETE FROM holds WHERE pipe = {pipe} AND kind = 'upload';
      DELETE FROM staged WHERE pipe = {pipe};
      UPDATE runs
        SET state = 'failed', epoch = nextval('fencing_epochs'), error_msg = @error_msg, updated_ms = {now}
        WHERE key = @key;
      SELECT to_json({failed: true});
    ",

    # PUBLISH key epoch format artifact_id result_inline size_bytes owner (fenced, first-writer publication)
    publish = "
      SELECT error('tarshare_cancelled: Run was cancelled: ' || @key)
        WHERE EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'cancelled');

      -- Check artifact exists if non-inline and not already published
      SELECT error('tarshare_storage_error: Artifact is not committed: ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published')
          AND (@result_inline IS NULL OR @result_inline = '')
          AND NOT EXISTS (SELECT 1 FROM artifacts WHERE id = @artifact_id);

      -- Fence on active lease + epoch if not already published
      SELECT error('tarshare_epoch_lost: Lease or epoch no longer valid for ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published')
          AND NOT EXISTS (
            SELECT 1 FROM runs r JOIN leases l ON l.key = r.key
            WHERE r.key = @key AND r.state = 'running'
              AND l.pipe = {pipe} AND r.epoch = CAST(@epoch AS BIGINT)
          );

      CREATE TEMP TABLE IF NOT EXISTS _pub_pre (was_pub BOOLEAN);
      DELETE FROM _pub_pre;
      INSERT INTO _pub_pre SELECT EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published');

      -- Only place read_hold when another writer already published a different external artifact
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, r.artifact_id, 'read', {now}
        FROM runs r
        WHERE (SELECT was_pub FROM _pub_pre LIMIT 1)
          AND r.key = @key AND r.state = 'published'
          AND r.artifact_id IS NOT NULL AND r.result_inline IS NULL
          AND r.artifact_id IS DISTINCT FROM NULLIF(@artifact_id, '')
        ON CONFLICT DO NOTHING;

      UPDATE runs
        SET state = 'published',
            epoch = nextval('fencing_epochs'),
            artifact_id = NULLIF(@artifact_id, ''),
            format = COALESCE(@format, 'rds'),
            result_inline = NULLIF(@result_inline, ''),
            size_bytes = CAST(COALESCE(NULLIF(@size_bytes, ''), '0') AS BIGINT),
            wake_at_ms = NULL,
            wait_signal = NULL,
            error_msg = NULL,
            updated_ms = {now},
            last_access_ms = {now}
        WHERE key = @key AND state = 'running'
          AND EXISTS (SELECT 1 FROM leases WHERE key = @key AND pipe = {pipe});

      DELETE FROM leases WHERE key = @key AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published');
      DELETE FROM events WHERE key = @key AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published');
      DELETE FROM signals WHERE key = @key AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published');
      DELETE FROM holds WHERE pipe = {pipe} AND artifact_id = @artifact_id AND kind = 'upload';

      INSERT INTO pins (owner, key, created_ms)
        SELECT @owner, @key, {now}
        WHERE @owner IS NOT NULL AND @owner <> ''
          AND EXISTS (SELECT 1 FROM runs WHERE key = @key AND state = 'published')
        ON CONFLICT DO NOTHING;

      SELECT to_json({
        state: state,
        won: (NOT (SELECT was_pub FROM _pub_pre LIMIT 1)) OR (artifact_id IS NOT DISTINCT FROM NULLIF(@artifact_id, '')),
        artifact_id: artifact_id,
        format: format,
        result_inline: result_inline,
        size_bytes: size_bytes
      }) FROM runs WHERE key = @key;
    ",

    # HAVE_ARTIFACT: checks existence and atomically places an upload_hold if present!
    have_artifact = "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        SELECT {pipe}, id, 'upload', {now}
        FROM artifacts WHERE id = @artifact_id
        ON CONFLICT DO NOTHING;
      SELECT to_json({
        exists: EXISTS (SELECT 1 FROM artifacts WHERE id = @artifact_id),
        obj_key: COALESCE((SELECT obj_key FROM artifacts WHERE id = @artifact_id), ''),
        size_bytes: COALESCE((SELECT size_bytes FROM artifacts WHERE id = @artifact_id), 0)
      });
    ",

    # COMMIT_ARTIFACT: server derives obj_key from validated SHA-256 artifact_id & verifies blob!
    commit_artifact = if (!obj_is_s3) {
      "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      CREATE TEMP TABLE IF NOT EXISTS _ca_st (ok BOOLEAN, sz BIGINT, sha VARCHAR);
      DELETE FROM _ca_st;
      INSERT INTO _ca_st
        SELECT s.exists, s.size,
               CASE WHEN s.exists THEN ducknng_vfs_sha256('{obj_root}/blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id).sha256 ELSE '' END
        FROM (SELECT ducknng_obj_stat('{obj}', 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id) AS s);
      SELECT error('tarshare_storage_error: Object missing in blob store: ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM _ca_st WHERE ok);
      SELECT error('tarshare_storage_error: Object SHA-256 mismatch on commit: ' || @artifact_id)
        WHERE EXISTS (SELECT 1 FROM _ca_st WHERE sha <> @artifact_id);
      INSERT INTO artifacts (id, obj_key, size_bytes, format, created_ms)
        SELECT @artifact_id, 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id,
               (SELECT sz FROM _ca_st LIMIT 1), COALESCE(@format, 'rds'), {now}
        ON CONFLICT DO NOTHING;
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        VALUES ({pipe}, @artifact_id, 'upload', {now})
        ON CONFLICT DO NOTHING;
      SELECT to_json({committed: true, artifact_id: @artifact_id});
      "
    } else {
      "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      CREATE TEMP TABLE IF NOT EXISTS _ca_st (ok BOOLEAN, sz BIGINT);
      DELETE FROM _ca_st;
      INSERT INTO _ca_st
        SELECT s.exists, s.size
        FROM (SELECT ducknng_obj_stat('{obj}', 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id) AS s);
      SELECT error('tarshare_storage_error: Object missing in blob store: ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM _ca_st WHERE ok);
      INSERT INTO artifacts (id, obj_key, size_bytes, format, created_ms)
        SELECT @artifact_id, 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id,
               (SELECT sz FROM _ca_st LIMIT 1), COALESCE(@format, 'rds'), {now}
        ON CONFLICT DO NOTHING;
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        VALUES ({pipe}, @artifact_id, 'upload', {now})
        ON CONFLICT DO NOTHING;
      SELECT to_json({committed: true, artifact_id: @artifact_id});
      "
    },

    # PUT_CHUNK: relay chunk upload (body in $2 BLOB)
    put_chunk = "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      INSERT INTO staged (pipe, artifact_id, seq, bytes)
        VALUES ({pipe}, @artifact_id, CAST(@seq AS INTEGER), $2)
        ON CONFLICT (pipe, artifact_id, seq) DO UPDATE SET bytes = EXCLUDED.bytes;
      INSERT INTO holds (pipe, artifact_id, kind, created_ms)
        VALUES ({pipe}, @artifact_id, 'upload', {now})
        ON CONFLICT DO NOTHING;
      SELECT to_json({ok: true});
    ",

    # PUT_COMMIT: assemble staged chunks -> server-derived obj_key + SHA-256 verification!
    put_commit = "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      CREATE TEMP TABLE IF NOT EXISTS _pc_body (b BLOB, sha VARCHAR, sz BIGINT);
      DELETE FROM _pc_body;
      INSERT INTO _pc_body
        SELECT joined, sha256(joined), octet_length(joined)
        FROM (
          SELECT list_reduce(list(bytes ORDER BY seq), lambda x, y: x || y) AS joined
          FROM staged WHERE pipe = {pipe} AND artifact_id = @artifact_id
        ) WHERE joined IS NOT NULL;
      SELECT error('tarshare_storage_error: No staged chunks for ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM _pc_body);
      SELECT error('tarshare_storage_error: SHA-256 mismatch committing ' || @artifact_id)
        WHERE EXISTS (SELECT 1 FROM _pc_body WHERE sha <> @artifact_id);

      CREATE TEMP TABLE IF NOT EXISTS _pc_put (ok BOOLEAN, conflict BOOLEAN);
      DELETE FROM _pc_put;
      INSERT INTO _pc_put
        SELECT r.ok, r.conflict
        FROM (
          SELECT ducknng_obj_put(
            '{obj}', 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id,
            (SELECT b FROM _pc_body LIMIT 1), '*', NULL
          ) AS r
        );
      SELECT error('tarshare_storage_error: Blob store put failed for ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM _pc_put WHERE ok OR conflict);

      INSERT INTO artifacts (id, obj_key, size_bytes, format, created_ms)
        SELECT @artifact_id, 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id,
               (SELECT sz FROM _pc_body LIMIT 1), COALESCE(@format, 'rds'), {now}
        ON CONFLICT DO NOTHING;
      DELETE FROM staged WHERE pipe = {pipe} AND artifact_id = @artifact_id;
      SELECT to_json({committed: true, artifact_id: @artifact_id});
    ",

    # GET_CHUNK: relay chunk download using validated server-derived obj_key
    get_chunk = if (!obj_is_s3) {
      "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      SELECT error('tarshare_storage_error: Artifact not found: ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM artifacts WHERE id = @artifact_id);
      SELECT ducknng_vfs_read(
        '{obj_root}/blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id,
        CAST(@offset AS BIGINT),
        CAST(@length AS BIGINT)
      );
      "
    } else {
      "
      SELECT error('tarshare_storage_error: Invalid artifact_id')
        WHERE @artifact_id IS NULL OR NOT regexp_matches(@artifact_id, '^[0-9a-f]{64}$');
      SELECT error('tarshare_storage_error: Artifact not found: ' || @artifact_id)
        WHERE NOT EXISTS (SELECT 1 FROM artifacts WHERE id = @artifact_id);
      SELECT (ducknng_obj_get('{obj}', 'blobs/' || substr(@artifact_id, 1, 2) || '/' || @artifact_id).body)[
        (CAST(@offset AS BIGINT) + 1) : (CAST(@offset AS BIGINT) + CAST(@length AS BIGINT))
      ];
      "
    },

    # Dedicated targets CAS repository verbs (keyed by targets key, isolated from run-GC!)
    cas_commit = "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      CREATE TEMP TABLE IF NOT EXISTS _cc_st (ok BOOLEAN, sz BIGINT);
      DELETE FROM _cc_st;
      INSERT INTO _cc_st
        SELECT s.exists, s.size
        FROM (SELECT ducknng_obj_stat('{obj}', 'cas/' || substr(@key, 1, 2) || '/' || @key) AS s);
      SELECT error('tarshare_storage_error: CAS object missing: ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM _cc_st WHERE ok);
      INSERT INTO cas_objects (key, obj_key, size_bytes, created_ms)
        SELECT @key, 'cas/' || substr(@key, 1, 2) || '/' || @key, (SELECT sz FROM _cc_st LIMIT 1), {now}
        ON CONFLICT DO NOTHING;
      SELECT to_json({committed: true, key: @key});
    ",

    cas_put_chunk = "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      INSERT INTO cas_staged (pipe, key, seq, bytes)
        VALUES ({pipe}, @key, CAST(@seq AS INTEGER), $2)
        ON CONFLICT (pipe, key, seq) DO UPDATE SET bytes = EXCLUDED.bytes;
      SELECT to_json({ok: true});
    ",

    cas_put_commit = "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      CREATE TEMP TABLE IF NOT EXISTS _cpc_body (b BLOB, sz BIGINT);
      DELETE FROM _cpc_body;
      INSERT INTO _cpc_body
        SELECT joined, octet_length(joined)
        FROM (
          SELECT list_reduce(list(bytes ORDER BY seq), lambda x, y: x || y) AS joined
          FROM cas_staged WHERE pipe = {pipe} AND key = @key
        ) WHERE joined IS NOT NULL;
      SELECT error('tarshare_storage_error: No staged CAS chunks for ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM _cpc_body);
      CREATE TEMP TABLE IF NOT EXISTS _cpc_put (ok BOOLEAN, conflict BOOLEAN);
      DELETE FROM _cpc_put;
      INSERT INTO _cpc_put
        SELECT r.ok, r.conflict
        FROM (
          SELECT ducknng_obj_put(
            '{obj}', 'cas/' || substr(@key, 1, 2) || '/' || @key,
            (SELECT b FROM _cpc_body LIMIT 1), '*', NULL
          ) AS r
        );
      SELECT error('tarshare_storage_error: CAS blob put failed for ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM _cpc_put WHERE ok OR conflict);
      INSERT INTO cas_objects (key, obj_key, size_bytes, created_ms)
        SELECT @key, 'cas/' || substr(@key, 1, 2) || '/' || @key, (SELECT sz FROM _cpc_body LIMIT 1), {now}
        ON CONFLICT DO NOTHING;
      DELETE FROM cas_staged WHERE pipe = {pipe} AND key = @key;
      SELECT to_json({committed: true, key: @key});
    ",

    cas_stat = "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      SELECT to_json({
        exists: EXISTS (SELECT 1 FROM cas_objects WHERE key = @key),
        size_bytes: COALESCE((SELECT size_bytes FROM cas_objects WHERE key = @key), 0)
      });
    ",

    cas_list = "
      SELECT COALESCE(to_json(list(c.key)), '[]')
      FROM cas_objects c
      WHERE c.key IN (SELECT unnest(CAST(json_extract($1, '$.keys') AS VARCHAR[])));
    ",

    cas_get_chunk = if (!obj_is_s3) {
      "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      SELECT error('tarshare_storage_error: CAS object not found: ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM cas_objects WHERE key = @key);
      SELECT ducknng_vfs_read(
        '{obj_root}/cas/' || substr(@key, 1, 2) || '/' || @key,
        CAST(@offset AS BIGINT),
        CAST(@length AS BIGINT)
      );
      "
    } else {
      "
      SELECT error('tarshare_storage_error: Invalid CAS key')
        WHERE @key IS NULL OR NOT regexp_matches(@key, '^[A-Za-z0-9._-]+$') OR length(@key) < 2;
      SELECT error('tarshare_storage_error: CAS object not found: ' || @key)
        WHERE NOT EXISTS (SELECT 1 FROM cas_objects WHERE key = @key);
      SELECT (ducknng_obj_get('{obj}', 'cas/' || substr(@key, 1, 2) || '/' || @key).body)[
        (CAST(@offset AS BIGINT) + 1) : (CAST(@offset AS BIGINT) + CAST(@length AS BIGINT))
      ];
      "
    },

    # RELEASE_HOLD: drops connection-scoped read_hold after fetch finishes
    release_hold = "
      DELETE FROM holds WHERE pipe = {pipe} AND artifact_id = @artifact_id AND kind = COALESCE(@kind, 'read');
      SELECT to_json({ok: true});
    ",

    # Inspection verbs
    list_runs = paste(wake_sql, "
      SELECT COALESCE(to_json(list({
        key: key, state: state, epoch: epoch, format: format,
        artifact_id: artifact_id, parent_key: parent_key, handler: handler,
        size_bytes: size_bytes, wake_at_ms: wake_at_ms, wait_signal: wait_signal,
        error_msg: error_msg, created_ms: created_ms, updated_ms: updated_ms,
        last_access_ms: last_access_ms
      } ORDER BY created_ms DESC)), '[]')
      FROM runs
      WHERE (@state IS NULL OR @state = '' OR state = @state);
    "),

    list_events = "
      SELECT COALESCE(to_json(list({
        key: key, seq: seq, name: name, state: state, format: format,
        artifact_id: artifact_id, attempts: attempts, error_msg: error_msg,
        updated_ms: updated_ms
      } ORDER BY seq ASC)), '[]')
      FROM events WHERE key = @key;
    ",

    # Retention & Pin Sync (PinsHold: only pin published runs)
    retain = "
      INSERT INTO pins (owner, key, created_ms)
        SELECT @owner, k, {now}
        FROM (SELECT unnest(CAST(json_extract($1, '$.keys') AS VARCHAR[])) AS k)
        WHERE EXISTS (SELECT 1 FROM runs WHERE runs.key = k AND runs.state = 'published')
        ON CONFLICT DO NOTHING;
      SELECT to_json({ok: true});
    ",

    release = "
      DELETE FROM pins
        WHERE owner = @owner
          AND (@keys IS NULL
               OR key IN (SELECT unnest(CAST(json_extract($1, '$.keys') AS VARCHAR[]))));
      SELECT to_json({ok: true});
    ",

    sync_pins = "
      DELETE FROM pins WHERE owner = @owner;
      INSERT INTO pins (owner, key, created_ms)
        SELECT @owner, k, {now}
        FROM (SELECT unnest(CAST(json_extract($1, '$.keys') AS VARCHAR[])) AS k)
        WHERE EXISTS (SELECT 1 FROM runs WHERE runs.key = k AND runs.state = 'published')
        ON CONFLICT DO NOTHING;
      SELECT to_json({pinned: (SELECT COUNT(*) FROM pins WHERE owner = @owner)});
    ",

    # Two-phase GC (Phase 1: GCIndex with LRU + max_age + run_ttl; Phase 2: GCSweep with ducknng_obj_delete!)
    collect = paste0("
      CREATE TEMP TABLE IF NOT EXISTS _gc_evict (key VARCHAR, is_open BOOLEAN);
      DELETE FROM _gc_evict;

      -- Unpinned published runs exceeding max_age or LRU max_bytes budget
      WITH unpinned AS (
        SELECT r.key, r.size_bytes, r.last_access_ms,
               SUM(r.size_bytes) OVER (ORDER BY r.last_access_ms DESC, r.key DESC
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_bytes
        FROM runs r
        WHERE r.state = 'published'
          AND NOT EXISTS (SELECT 1 FROM pins p WHERE p.key = r.key)
      )
      INSERT INTO _gc_evict
        SELECT key, FALSE FROM unpinned
        WHERE (NULLIF(@max_age_ms, '') IS NOT NULL AND ({now} - last_access_ms) >= CAST(@max_age_ms AS BIGINT))
           OR (NULLIF(@max_bytes, '') IS NOT NULL AND cum_bytes > CAST(@max_bytes AS BIGINT));

      -- Abandoned open / terminal non-published runs exceeding run_ttl (without live lease)
      INSERT INTO _gc_evict
        SELECT r.key, TRUE FROM runs r
        WHERE r.state IN ('runnable', 'suspended', 'cancelled', 'failed')
          AND NOT EXISTS (SELECT 1 FROM leases l WHERE l.key = r.key)
          AND NULLIF(@run_ttl_ms, '') IS NOT NULL
          AND ({now} - r.updated_ms) >= CAST(@run_ttl_ms AS BIGINT);

      -- Phase 1: Index deletion (unless dry_run)
      DELETE FROM events WHERE NOT CAST(@dry_run AS BOOLEAN)
        AND key IN (SELECT key FROM _gc_evict);
      DELETE FROM signals WHERE NOT CAST(@dry_run AS BOOLEAN)
        AND key IN (SELECT key FROM _gc_evict);
      DELETE FROM runs WHERE NOT CAST(@dry_run AS BOOLEAN)
        AND key IN (SELECT key FROM _gc_evict);

      -- Phase 2: Physical artifact sweep via ducknng_obj_delete (protected by runs, events, signals, holds, staged!)
      CREATE TEMP TABLE IF NOT EXISTS _gc_arts (id VARCHAR, obj_key VARCHAR, size_bytes BIGINT);
      DELETE FROM _gc_arts;
      INSERT INTO _gc_arts
        SELECT a.id, a.obj_key, a.size_bytes
        FROM artifacts a
        WHERE a.id NOT IN (
          SELECT artifact_id FROM runs WHERE artifact_id IS NOT NULL AND key NOT IN (SELECT key FROM _gc_evict)
          UNION SELECT artifact_id FROM events WHERE artifact_id IS NOT NULL AND key NOT IN (SELECT key FROM _gc_evict)
          UNION SELECT artifact_id FROM signals WHERE artifact_id IS NOT NULL AND key NOT IN (SELECT key FROM _gc_evict)
          UNION SELECT artifact_id FROM holds
          UNION SELECT artifact_id FROM staged
        );

      CREATE TEMP TABLE IF NOT EXISTS _gc_del_ids (id VARCHAR, size_bytes BIGINT);
      DELETE FROM _gc_del_ids;
      INSERT INTO _gc_del_ids
        SELECT id, size_bytes
        FROM (
          SELECT id, size_bytes, ducknng_obj_delete('{obj}', obj_key) AS d
          FROM _gc_arts
          WHERE NOT CAST(@dry_run AS BOOLEAN)
        )
        WHERE d.deleted OR NOT d.conflict;
      DELETE FROM artifacts WHERE NOT CAST(@dry_run AS BOOLEAN) AND id IN (SELECT id FROM _gc_del_ids);

      SELECT to_json({
        evicted_runs: (SELECT COUNT(*) FROM _gc_evict WHERE NOT is_open),
        reaped_open_runs: (SELECT COUNT(*) FROM _gc_evict WHERE is_open),
        deleted_artifacts: CASE WHEN CAST(@dry_run AS BOOLEAN)
          THEN (SELECT COUNT(*) FROM _gc_arts)
          ELSE (SELECT COUNT(*) FROM _gc_del_ids) END,
        freed_bytes: CASE WHEN CAST(@dry_run AS BOOLEAN)
          THEN COALESCE((SELECT SUM(size_bytes) FROM _gc_arts), 0)
          ELSE COALESCE((SELECT SUM(size_bytes) FROM _gc_del_ids), 0) END,
        retained_runs: (SELECT COUNT(*) FROM runs WHERE state = 'published' AND key NOT IN (SELECT key FROM _gc_evict)),
        retained_bytes: COALESCE((SELECT SUM(size_bytes) FROM runs WHERE state = 'published' AND key NOT IN (SELECT key FROM _gc_evict)), 0),
        dry_run: CAST(@dry_run AS BOOLEAN)
      });
    ")
  )

  # Pipe-close cleanup for connection-scoped leases and holds.
  # Release dead pipes' leases, bump epochs on their running runs (moving running -> runnable),
  # and drop their read/upload holds and staged chunks.
  pipe_close <- fill("
    UPDATE runs
      SET state = 'runnable', epoch = nextval('fencing_epochs'), updated_ms = {now}
      WHERE state = 'running'
        AND key IN (SELECT key FROM leases WHERE pipe NOT IN {live});
    DELETE FROM leases WHERE pipe NOT IN {live};
    DELETE FROM holds WHERE pipe NOT IN {live};
    DELETE FROM staged WHERE pipe NOT IN {live};
    DELETE FROM cas_staged WHERE pipe NOT IN {live};
  ")

  wake_timers <- fill(wake_sql)
  auto_gc <- fill(paste0("
    DELETE FROM artifacts
      WHERE id NOT IN (", ref_artifacts, ")
        AND ({now} - created_ms) > 60000
        AND ducknng_obj_delete('{obj}', obj_key).deleted = TRUE;
  "))

  list(
    methods = lapply(methods, fill),
    pipe_close = pipe_close,
    wake_timers = wake_timers,
    auto_gc = auto_gc
  )
}
