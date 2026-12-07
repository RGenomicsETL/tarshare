#' Serve a tarshare store
#'
#' Starts a store in this R process. The store is a DuckDB database with the
#' 'ducknng' extension: it holds the result index, the leases, the durable steps,
#' the task calls and, unless `objects` names a DuckLake, the content objects.
#' Each protocol verb is a SQL method registered with 'ducknng', so the
#' server runs no R code for a request. Leases belong to the client connection
#' that took them: when that connection closes, its leases, staged uploads and
#' holds are deleted, and another client can take the key at once.
#'
#' The server runs on threads owned by 'ducknng'; this function returns after
#' the listener starts. Keep the R process alive while clients use the store,
#' for example with `wait = TRUE` in a dedicated `Rscript`.
#'
#' @param path Directory for the store database, or `NULL` for a store held in
#'   memory that ends with the process.
#' @param url Listen URL: `tcp://`, `tls+tcp://`, `ipc://` or `inproc://`. A
#'   `tcp://` URL on a host other than the loopback interface requires `tls` or
#'   `insecure = TRUE`. Port `0` selects a free port; see the `url` field of the
#'   result.
#' @param objects `NULL` to keep content objects in the store database, or a
#'   [tarshare_lake()] description to keep them in a DuckLake.
#' @param tls `NULL`, or a list with `cert_key`, the path to one PEM file which
#'   holds the server certificate and its private key, and optionally `password`.
#'   Supply `ca` (a PEM file of trusted client certificate authorities) to
#'   require mutual TLS from every client, and optionally `peers` (a character
#'   vector of allowed verified peer identities such as `"tls:cn:worker"` or
#'   `"tls:san:worker.example.org"`) to restrict which signed certificates are
#'   admitted.
#' @param insecure Allow plain `tcp://` on an address other than loopback.
#' @param collect_every Seconds between automatic collections; see
#'   [tarshare_collect()].
#' @param wait Block the R process while the server runs.
#' @return A `tarshare_server` object with fields `url`, `path` and `objects`.
#'   Pass it to [tarshare_stop()] to stop the server.
#' @seealso [tarshare_connect()] for clients.
#' @export
tarshare_serve <- function(path = NULL, url = "tcp://127.0.0.1:0", objects = NULL,
                           tls = NULL, insecure = FALSE, collect_every = 3600,
                           wait = FALSE) {
  tarshare_string(url, "url")
  tarshare_flag(insecure, "insecure")
  tarshare_flag(wait, "wait")
  tarshare_seconds(collect_every, "collect_every", positive = TRUE)
  tarshare_url_check(url, tls, insecure)
  if (!is.null(objects) && !inherits(objects, "tarshare_lake")) {
    stop("objects must be NULL or a tarshare_lake() description.", call. = FALSE)
  }
  dbdir <- ":memory:"
  if (!is.null(path)) {
    tarshare_string(path, "path")
    tarshare_mkdir(path)
    path <- normalizePath(path, winslash = "/")
    dbdir <- file.path(path, "tarshare.duckdb")
  }
  con <- Rducknng::rducknng_connect()
  server <- structure(list(con = con, url = url, path = path, objects = objects,
                           service = paste0("tarshare-", tarshare_nonce())),
                      class = "tarshare_server")
  ok <- FALSE
  on.exit(if (!ok) tarshare_stop(server), add = TRUE)
  tarshare_server_sql(con, "INSTALL json", "LOAD json",
                      sprintf("ATTACH %s AS store", DBI::dbQuoteString(con, dbdir)),
                      "USE store")
  tarshare_server_schema(con, objects)
  tls_id <- if (is.null(tls)) 0 else tarshare_tls_config(con, tls, server = TRUE)
  tarshare_server_sql(con, "SELECT ducknng_unregister_family('query')")
  verbs <- tarshare_verbs(server$service, if (is.null(objects)) "objects" else "lake.objects",
                          lake = !is.null(objects))
  for (name in names(verbs$methods)) {
    DBI::dbGetQuery(con, "SELECT ducknng_register_sql_method(?, ?, '{}')",
                    params = list(paste0("tarshare_", name), verbs$methods[[name]]))
  }
  # One chunk plus its JSON fields in a request, or one chunk in a reply.
  frame <- tarshare_chunk_size + 2^16
  tarshare_server_sql(con,
    sprintf("SELECT ducknng_set_method_limits('tarshare_put', %.0f, 0)", frame),
    sprintf("SELECT ducknng_set_method_limits('tarshare_get', 0, %.0f)", frame))
  started <- DBI::dbGetQuery(con, sprintf(
    "SELECT ducknng_start_server(?, ?, 1, %.0f, 300000, %s::UBIGINT) AS ok",
    frame, format(tls_id, scientific = FALSE)
  ), params = list(server$service, url))$ok
  if (!isTRUE(started)) tarshare_storage_error("The store listener did not start.")
  server$url <- DBI::dbGetQuery(con, "SELECT listen FROM ducknng_list_servers() WHERE name = ?",
                                params = list(server$service))$listen[[1L]]
  DBI::dbGetQuery(con, "SELECT ducknng_register_pipe_close_hook(?, 'release', ?)",
                  params = list(server$service, verbs$pipe_close))
  for (hook in names(verbs$collect)) {
    DBI::dbGetQuery(con, sprintf(
      "SELECT ducknng_register_timer_hook(?, ?, ?, %.0f::UBIGINT)", collect_every * 1000
    ), params = list(server$service, hook, verbs$collect[[hook]]))
  }
  ok <- TRUE
  if (wait) repeat Sys.sleep(3600)
  server
}

#' Describe a DuckLake for content objects
#'
#' A served store can keep its content objects in a DuckLake while the
#' result index, leases and steps stay in the store database. The data
#' path can be a local directory or an object store URL such as `s3://`;
#' credentials come from DuckDB secrets created by `setup`.
#'
#' @param data_path Directory or URL for the DuckLake data files.
#' @param catalog DuckLake catalog database, for example a DuckDB file path.
#' @param setup Character vector of SQL statements to run before attaching,
#'   such as `CREATE SECRET`.
#' @return A `tarshare_lake` description for [tarshare_serve()].
#' @export
tarshare_lake <- function(data_path, catalog, setup = character()) {
  tarshare_string(data_path, "data_path")
  tarshare_string(catalog, "catalog")
  if (!is.character(setup) || anyNA(setup)) {
    stop("setup must be a character vector of SQL statements.", call. = FALSE)
  }
  structure(list(data_path = data_path, catalog = catalog, setup = setup),
            class = "tarshare_lake")
}

#' Stop a served store
#'
#' @param server A [tarshare_serve()] result.
#' @return `NULL`, invisibly.
#' @export
tarshare_stop <- function(server) {
  if (!inherits(server, "tarshare_server")) {
    stop("server must be a tarshare_serve() result.", call. = FALSE)
  }
  con <- server$con
  if (!DBI::dbIsValid(con)) return(invisible(NULL))
  try(DBI::dbGetQuery(con, "SELECT ducknng_stop_server(?)", params = list(server$service)),
      silent = TRUE)
  attached <- DBI::dbGetQuery(con, "SELECT database_name FROM duckdb_databases()")$database_name
  DBI::dbExecute(con, "USE memory")
  for (name in intersect(c("lake", "store"), attached)) {
    DBI::dbExecute(con, paste("DETACH", name))
  }
  invisible(NULL)
}

# Each server runs in its own in-memory host database, with the store file
# attached. A database that has loaded ducknng stays open until the process
# ends, because the ducknng runtime holds connections to it, so stopping a
# server detaches the store file to release it.

#' @export
print.tarshare_server <- function(x, ...) {
  cat("<tarshare_server> ", x$url, "\n", sep = "")
  invisible(x)
}

tarshare_nonce <- function() {
  digest::digest(list(Sys.getpid(), Sys.time(), tempfile()), algo = "sha256")
}

tarshare_server_sql <- function(con, ...) {
  for (statement in c(...)) {
    tryCatch(DBI::dbExecute(con, statement), error = function(error) {
      msg <- conditionMessage(error)
      if (grepl("Could not set lock on file", msg, fixed = TRUE)) {
        tarshare_storage_error(
          paste0("The store database is open in another process; ",
                 "use tarshare_serve() to share it across processes: ", msg),
          parent = error
        )
      }
      tarshare_storage_error(paste0("Store setup failed at '", statement, "': ", msg),
                             parent = error)
    })
  }
}

tarshare_server_schema <- function(con, objects) {
  tarshare_server_sql(con,
    "CREATE TABLE IF NOT EXISTS results (key VARCHAR PRIMARY KEY, object VARCHAR NOT NULL,
       format VARCHAR NOT NULL, created TIMESTAMPTZ NOT NULL)",
    "CREATE TABLE IF NOT EXISTS pins (owner VARCHAR, key VARCHAR, PRIMARY KEY (owner, key))",
    "CREATE TABLE IF NOT EXISTS steps (key VARCHAR, name VARCHAR, object VARCHAR NOT NULL,
       PRIMARY KEY (key, name))",
    "CREATE TABLE IF NOT EXISTS calls (key VARCHAR PRIMARY KEY, name VARCHAR NOT NULL,
       input VARCHAR NOT NULL, state VARCHAR NOT NULL, attempts INTEGER NOT NULL,
       max_attempts INTEGER NOT NULL, error VARCHAR, created TIMESTAMPTZ NOT NULL)",
    # Leases, staged chunks and holds belong to live connections. A restarted
    # server has no connections, so these tables start empty.
    "CREATE OR REPLACE TABLE leases (key VARCHAR PRIMARY KEY, pipe UBIGINT NOT NULL,
       attempt INTEGER)",
    "CREATE OR REPLACE TABLE staged (pipe UBIGINT, hash VARCHAR, seq INTEGER,
       bytes BLOB NOT NULL, PRIMARY KEY (pipe, hash, seq))",
    "CREATE OR REPLACE TABLE holds (pipe UBIGINT, hash VARCHAR, PRIMARY KEY (pipe, hash))",
    "UPDATE calls SET state = 'failed' WHERE state = 'queued' AND attempts >= max_attempts"
  )
  if (is.null(objects)) {
    tarshare_server_sql(con,
      # DuckDB looks rows up through an index on one column only, so a chunk has
      # a single key; reading `bytes` through a scan costs the whole table.
      "CREATE TABLE IF NOT EXISTS objects (chunk VARCHAR PRIMARY KEY, hash VARCHAR NOT NULL,
         seq INTEGER NOT NULL, bytes BLOB NOT NULL)")
    return(invisible(NULL))
  }
  tarshare_server_sql(con, "INSTALL ducklake", "LOAD ducklake", objects$setup,
    sprintf("ATTACH %s AS lake (DATA_PATH %s)",
            DBI::dbQuoteString(con, paste0("ducklake:", objects$catalog)),
            DBI::dbQuoteString(con, objects$data_path)),
    # Every object goes to a data file; inlined rows would put content in the catalog.
    "CALL lake.set_option('data_inlining_row_limit', 0)",
    "CREATE TABLE IF NOT EXISTS lake.objects (chunk VARCHAR, hash VARCHAR, seq INTEGER, bytes BLOB)")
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
  # Client mode 0 verifies the server against ca; server mode 2 requires a
  # client certificate signed by ca (mutual TLS).
  auth_mode <- if (server && !is.null(tls$ca)) 2L else 0L
  id <- DBI::dbGetQuery(con, "SELECT ducknng_tls_config_from_files(?, ?, ?, ?) AS id",
    params = list(if (is.null(tls$cert_key)) "" else normalizePath(tls$cert_key),
                  if (is.null(tls$ca)) "" else normalizePath(tls$ca),
                  if (is.null(tls$password)) "" else tls$password,
                  auth_mode))$id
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
      stop("A tcp:// URL off the loopback interface needs tls+tcp:// or insecure = TRUE.",
           call. = FALSE)
    }
  }
  invisible(url)
}

# The verbs are SQL owned by the server. Each runs in one transaction and binds
# the request JSON as $1, where `@name` reads one field, and a raw body as $2.
# The reply is the first value of the last statement: bytes for a BLOB, JSON
# otherwise.
tarshare_verbs <- function(service, objects, lake) {
  pipe <- "(SELECT pipe_id FROM ducknng_request_subject())"
  live <- sprintf("(SELECT pipe_id FROM ducknng_list_pipes('%s'))", service)
  # Verbs run on a connection of their own, so each selects the store first.
  fill <- function(sql) {
    sql <- paste("USE store;", sql)
    sql <- gsub("{pipe}", pipe, sql, fixed = TRUE)
    sql <- gsub("{objects}", objects, sql, fixed = TRUE)
    sql <- gsub("{live}", live, sql, fixed = TRUE)
    gsub("@([a-z_]+)", "((\\$1::JSON)->>'\\1')", sql)
  }
  lease <- "SELECT error('tarshare_lease_lost: This connection does not hold the lease for ' || @key)
    WHERE NOT EXISTS (SELECT 1 FROM leases WHERE key = @key AND pipe = {pipe});"
  present <- "SELECT error('tarshare_storage_error: Object is not in the store: ' || @object)
    WHERE NOT EXISTS (SELECT 1 FROM {objects} WHERE hash = @object);"
  # Put-if-absent decides what a key records, so a writer that lost its lease
  # may still record and publish, unless its call was cancelled.
  open <- "SELECT error('tarshare_lease_lost: The call was cancelled: ' || @key)
    WHERE EXISTS (SELECT 1 FROM calls WHERE key = @key AND state = 'cancelled');"
  referenced <- "SELECT object FROM results UNION SELECT object FROM steps
    UNION SELECT input FROM calls UNION SELECT hash FROM holds UNION SELECT hash FROM staged"
  copy <- if (lake) {
    "MERGE INTO {objects} o USING (SELECT hash || '/' || seq AS chunk, hash, seq, bytes
       FROM staged WHERE pipe = {pipe} AND hash = @hash) s ON o.chunk = s.chunk
     WHEN NOT MATCHED THEN INSERT VALUES (s.chunk, s.hash, s.seq, s.bytes);"
  } else {
    "INSERT INTO {objects} SELECT hash || '/' || seq, hash, seq, bytes FROM staged
       WHERE pipe = {pipe} AND hash = @hash ON CONFLICT DO NOTHING;"
  }
  methods <- list(
    claim = "
      INSERT INTO pins SELECT @owner, @key
        WHERE EXISTS (SELECT 1 FROM results WHERE key = @key) ON CONFLICT DO NOTHING;
      INSERT INTO leases SELECT @key, {pipe}, NULL
        WHERE NOT EXISTS (SELECT 1 FROM results WHERE key = @key) ON CONFLICT DO NOTHING;
      SELECT to_json({state: CASE WHEN r.key IS NOT NULL THEN 'published'
                                  WHEN l.pipe = {pipe} THEN 'leased' ELSE 'busy' END,
                      object: r.object, format: r.format})
        FROM (SELECT 1) LEFT JOIN results r ON r.key = @key LEFT JOIN leases l ON l.key = @key;",
    lookup = "
      INSERT INTO pins SELECT @owner, @key
        WHERE EXISTS (SELECT 1 FROM results WHERE key = @key) ON CONFLICT DO NOTHING;
      SELECT to_json({object: object, format: format}) FROM results WHERE key = @key;",
    abandon = "DELETE FROM leases WHERE key = @key AND pipe = {pipe}; SELECT to_json(true);",
    step_begin = paste(lease, "
      SELECT to_json({object: (SELECT object FROM steps WHERE key = @key AND name = @name)});"),
    step_record = paste(open, present, "
      SELECT error('tarshare_lease_lost: The key is already published: ' || @key)
        WHERE EXISTS (SELECT 1 FROM results WHERE key = @key);
      INSERT INTO steps VALUES (@key, @name, @object) ON CONFLICT DO NOTHING;
      DELETE FROM holds WHERE pipe = {pipe} AND hash = @object;
      SELECT to_json({object: object}) FROM steps WHERE key = @key AND name = @name;"),
    publish = paste(open, present, "
      INSERT INTO results VALUES (@key, @object, @format, now()) ON CONFLICT DO NOTHING;
      INSERT INTO pins SELECT @owner, @key WHERE @owner IS NOT NULL ON CONFLICT DO NOTHING;
      UPDATE calls SET state = 'completed', error = NULL WHERE key = @key;
      DELETE FROM steps WHERE key = @key;
      DELETE FROM leases WHERE key = @key;
      DELETE FROM holds WHERE pipe = {pipe} AND hash = @object;
      SELECT to_json({object: object, format: format}) FROM results WHERE key = @key;"),
    have = "
      INSERT INTO holds SELECT {pipe}, @hash
        WHERE EXISTS (SELECT 1 FROM {objects} WHERE hash = @hash) ON CONFLICT DO NOTHING;
      SELECT to_json(EXISTS (SELECT 1 FROM holds WHERE pipe = {pipe} AND hash = @hash));",
    put = "
      INSERT INTO staged VALUES ({pipe}, @hash, (@seq)::INTEGER, $2)
        ON CONFLICT DO NOTHING;
      SELECT to_json(true);",
    put_end = paste("
      SELECT error('tarshare_storage_error: Uploaded chunks do not match object ' || @hash)
        WHERE (SELECT count(*) = (@chunks)::INTEGER AND min(seq) = 0 AND
                      max(seq) = (@chunks)::INTEGER - 1 AND
                      sha256(string_agg(sha256(bytes), '' ORDER BY seq)) = @hash
                 FROM staged WHERE pipe = {pipe} AND hash = @hash) IS NOT TRUE;",
      copy, "SELECT to_json(true);"),
    put_hold = "
      SELECT error('tarshare_storage_error: Object was not committed: ' || @hash)
        WHERE NOT EXISTS (SELECT 1 FROM {objects} WHERE hash = @hash);
      DELETE FROM staged WHERE pipe = {pipe} AND hash = @hash;
      INSERT INTO holds VALUES ({pipe}, @hash) ON CONFLICT DO NOTHING;
      SELECT to_json(true);",
    stat = "SELECT to_json({chunks: count(*)}) FROM {objects} WHERE hash = @hash;",
    get = "
      SELECT error('tarshare_storage_error: Missing object chunk ' || @hash)
        WHERE NOT EXISTS (SELECT 1 FROM {objects} WHERE chunk = @hash || '/' || @seq);
      SELECT bytes FROM {objects} WHERE chunk = @hash || '/' || @seq;",
    retain = "
      INSERT INTO pins SELECT @owner, k
        FROM (SELECT unnest((($1::JSON)->'keys')::VARCHAR[]) AS k)
        WHERE k IN (SELECT key FROM results UNION SELECT key FROM calls) ON CONFLICT DO NOTHING;
      SELECT to_json(count(*)) FROM pins WHERE owner = @owner;",
    release = "
      DELETE FROM pins WHERE owner = @owner AND
        (coalesce(json_type($1::JSON, '$.keys'), 'NULL') = 'NULL' OR
         key IN (SELECT unnest((($1::JSON)->'keys')::VARCHAR[])));
      SELECT to_json(true);",
    references = "
      SELECT to_json(coalesce(list({owner: p.owner, key: p.key, object: r.object,
                                    format: r.format} ORDER BY p.owner, p.key), []))
        FROM pins p LEFT JOIN results r USING (key);",
    spawn = paste(present, "
      SELECT error('tarshare_spawn_conflict: Call ' || @key || ' exists with a different handler or input')
        WHERE EXISTS (SELECT 1 FROM calls WHERE key = @key AND (name <> @name OR input <> @object));
      INSERT INTO calls VALUES (@key, @name, @object, 'queued', 0, (@max_attempts)::INTEGER,
                                NULL, now()) ON CONFLICT DO NOTHING;
      INSERT INTO pins VALUES (@owner, @key) ON CONFLICT DO NOTHING;
      DELETE FROM holds WHERE pipe = {pipe} AND hash = @object;
      SELECT to_json(true);"),
    take = "
      INSERT INTO leases SELECT key, {pipe}, attempts + 1 FROM calls
        WHERE state = 'queued' AND attempts < max_attempts
          AND name IN (SELECT unnest((($1::JSON)->'names')::VARCHAR[]))
          AND key NOT IN (SELECT key FROM leases) AND key NOT IN (SELECT key FROM results)
        ORDER BY created, key LIMIT 1;
      UPDATE calls SET attempts = l.attempt FROM leases l
        WHERE l.key = calls.key AND l.pipe = {pipe} AND l.attempt > calls.attempts;
      SELECT to_json({key: c.key, name: c.name, input: c.input, attempt: l.attempt})
        FROM leases l JOIN calls c USING (key)
        WHERE l.pipe = {pipe} AND l.attempt IS NOT NULL AND l.attempt = c.attempts
          AND c.state = 'queued'
        ORDER BY c.created DESC LIMIT 1;",
    fail = paste(lease, "
      UPDATE calls SET error = @error,
        state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END
        WHERE key = @key;
      DELETE FROM steps WHERE key = @key
        AND key IN (SELECT key FROM calls WHERE state = 'failed');
      DELETE FROM leases WHERE key = @key;
      SELECT to_json(state) FROM calls WHERE key = @key;"),
    cancel = "
      UPDATE calls SET state = 'cancelled' WHERE key = @key AND state = 'queued';
      DELETE FROM leases WHERE key = @key
        AND key IN (SELECT key FROM calls WHERE state = 'cancelled');
      DELETE FROM steps WHERE key = @key
        AND key IN (SELECT key FROM calls WHERE state = 'cancelled');
      SELECT to_json((SELECT state FROM calls WHERE key = @key));",
    call_state = "
      SELECT to_json({state: CASE WHEN r.key IS NOT NULL THEN 'completed'
                                  WHEN c.key IS NULL THEN 'unknown'
                                  WHEN l.key IS NOT NULL THEN 'running' ELSE c.state END,
                      object: r.object, format: r.format, error: c.error,
                      attempts: c.attempts})
        FROM (SELECT 1) LEFT JOIN calls c ON c.key = @key
        LEFT JOIN results r ON r.key = @key LEFT JOIN leases l ON l.key = @key;",
    calls = "
      SELECT to_json(coalesce(list({key: c.key, name: c.name,
          state: CASE WHEN r.key IS NOT NULL THEN 'completed'
                      WHEN l.key IS NOT NULL THEN 'running' ELSE c.state END,
          attempts: c.attempts, max_attempts: c.max_attempts, error: c.error}
          ORDER BY c.created, c.key), []))
        FROM calls c LEFT JOIN results r USING (key) LEFT JOIN leases l USING (key);"
  )
  collect <- list(
    collect_index = "
      DELETE FROM leases WHERE pipe NOT IN {live};
      DELETE FROM staged WHERE pipe NOT IN {live};
      DELETE FROM holds WHERE pipe NOT IN {live};
      UPDATE calls SET error = coalesce(error, 'The worker connection closed.'),
        state = 'failed'
        WHERE state = 'queued' AND attempts >= max_attempts
          AND key NOT IN (SELECT key FROM leases);
      DELETE FROM results WHERE key NOT IN (SELECT key FROM pins);
      DELETE FROM calls WHERE state <> 'queued' AND key NOT IN (SELECT key FROM pins);
      DELETE FROM steps WHERE key IN (SELECT key FROM results)
        OR key IN (SELECT key FROM calls WHERE state IN ('failed', 'cancelled'));
      SELECT to_json(true);",
    collect_objects = paste0(
      "DELETE FROM {objects} WHERE hash NOT IN (", referenced, ");
       SELECT to_json(true);"),
    # Deleted DuckLake rows stay in their data files until the snapshots which
    # still see them expire.
    collect_files = if (lake) {
      "CALL ducklake_expire_snapshots('lake', older_than => now());
       CALL ducklake_cleanup_old_files('lake', cleanup_all => true);
       SELECT to_json(true);"
    } else {
      "SELECT to_json(true);"
    }
  )
  close <- "
    UPDATE calls SET error = 'The worker connection closed.',
      state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE state END
      WHERE key IN (SELECT key FROM leases WHERE pipe = {pipe} AND attempt IS NOT NULL)
        AND state = 'queued';
    DELETE FROM steps WHERE key IN (
      SELECT key FROM leases WHERE pipe = {pipe} AND attempt IS NOT NULL
    ) AND key IN (SELECT key FROM calls WHERE state = 'failed');
    DELETE FROM leases WHERE pipe = {pipe};
    DELETE FROM staged WHERE pipe = {pipe};
    DELETE FROM holds WHERE pipe = {pipe};"
  list(methods = lapply(c(methods, collect), fill), collect = lapply(collect, fill),
       pipe_close = fill(close))
}
