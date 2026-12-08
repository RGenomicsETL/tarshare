# Serverless celld-inspired Object-Store Backend for tarshare v2.
# Runs the exact TarshareV2 protocol over any ducknng_obj_* store (local dir or S3/MinIO/R2)
# using If-None-Match: * and If-Match: <etag> CAS + monotonic epoch fencing.

tarshare_obj_run_key <- function(key) {
  safe <- if (tarshare_is_safe_key(key)) key else paste0("k-", digest::digest(key, algo = "sha256"))
  paste0("runs/", safe, ".json")
}
tarshare_obj_pin_key <- function(owner) paste0("pins/", digest::digest(owner, algo = "sha256"), ".json")
tarshare_obj_blob_key <- function(artifact_id) {
  tarshare_valid_sha256(artifact_id)
  paste0("blobs/", substr(artifact_id, 1L, 2L), "/", artifact_id)
}

tarshare_obj_get_json <- function(con, obj_name, key) {
  res <- DBI::dbGetQuery(
    con, "SELECT ducknng_obj_get(?, ?) AS r",
    params = list(obj_name, key)
  )$r
  if (!isTRUE(res$found)) {
    return(list(found = FALSE, doc = NULL, etag = NULL))
  }
  txt <- rawToChar(res$body[[1L]])
  doc <- jsonlite::fromJSON(txt, simplifyVector = FALSE)
  list(found = TRUE, doc = doc, etag = res$etag[[1L]])
}

tarshare_obj_put_json <- function(con, obj_name, key, doc, if_none_match = NULL, if_match = NULL) {
  txt <- as.character(jsonlite::toJSON(doc, auto_unbox = TRUE, null = "null", digits = NA))
  raw_b <- charToRaw(enc2utf8(txt))
  inm <- if (is.null(if_none_match)) NA_character_ else as.character(if_none_match)
  im <- if (is.null(if_match)) NA_character_ else as.character(if_match)
  DBI::dbGetQuery(
    con, "SELECT ducknng_obj_put(?, ?, ?, ?, ?) AS r",
    params = list(obj_name, key, list(raw_b), inm, im)
  )$r
}

tarshare_obj_blob_exists <- function(con, obj_name, artifact_id) {
  bk <- tarshare_obj_blob_key(artifact_id)
  isTRUE(DBI::dbGetQuery(con, "SELECT ducknng_obj_stat(?, ?) AS r", params = list(obj_name, bk))$r$exists)
}

tarshare_obj_ls_all <- function(con, obj_name, prefix) {
  rows <- list()
  cursor <- NULL
  repeat {
    q <- if (is.null(cursor)) {
      sprintf("SELECT * FROM ducknng_obj_ls(%s, %s, max_keys := 1000)",
              tarshare_sql_quote(obj_name), tarshare_sql_quote(prefix))
    } else {
      sprintf("SELECT * FROM ducknng_obj_ls(%s, %s, max_keys := 1000, cursor := %s)",
              tarshare_sql_quote(obj_name), tarshare_sql_quote(prefix), tarshare_sql_quote(cursor))
    }
    df <- DBI::dbGetQuery(con, q)
    if (nrow(df) == 0L) break
    rows[[length(rows) + 1L]] <- df
    nc <- df$next_cursor[[nrow(df)]]
    if (is.na(nc) || !nzchar(nc)) break
    cursor <- nc
  }
  if (length(rows) == 0L) {
    return(data.frame(key = character(), size = numeric(), etag = character(),
                      mtime_ms = numeric(), next_cursor = character(),
                      stringsAsFactors = FALSE))
  }
  do.call(rbind, rows)
}

# Atomic Read-Modify-Write CAS loop on runs/<key>.json via If-None-Match / If-Match.
tarshare_obj_cas_run <- function(store, key, mutator, max_retries = 64L) {
  con <- store$con
  rkey <- tarshare_obj_run_key(key)
  for (attempt in seq_len(max_retries)) {
    got <- tarshare_obj_get_json(con, store$obj_name, rkey)
    res <- mutator(got$doc)
    if (!isTRUE(res$write)) return(res$out)
    put <- if (!got$found) {
      tarshare_obj_put_json(con, store$obj_name, rkey, res$doc, if_none_match = "*")
    } else {
      tarshare_obj_put_json(con, store$obj_name, rkey, res$doc, if_match = got$etag)
    }
    if (isTRUE(put$ok)) return(res$out)
    if (!isTRUE(put$conflict)) {
      tarshare_storage_error(paste("Object store CAS write failed for key:", key))
    }
    Sys.sleep(min(0.05, 0.002 * attempt))
  }
  tarshare_storage_error(paste("Object store CAS contention exceeded retries for key:", key))
}

# Atomic Read-Modify-Write CAS loop on pins/<owner_hash>.json.
tarshare_obj_cas_pins <- function(store, owner, mutator, max_retries = 64L) {
  if (is.null(owner) || !nzchar(owner)) return(invisible(NULL))
  con <- store$con
  pkey <- tarshare_obj_pin_key(owner)
  for (attempt in seq_len(max_retries)) {
    got <- tarshare_obj_get_json(con, store$obj_name, pkey)
    cur_keys <- if (got$found && is.list(got$doc$keys)) unlist(got$doc$keys, use.names = FALSE) else character()
    new_keys <- unique(as.character(mutator(cur_keys)))
    if (got$found && setequal(cur_keys, new_keys)) return(invisible(length(new_keys)))
    doc <- list(owner = owner, keys = as.list(sort(new_keys)), updated_ms = tarshare_now_ms())
    put <- if (!got$found) {
      tarshare_obj_put_json(con, store$obj_name, pkey, doc, if_none_match = "*")
    } else {
      tarshare_obj_put_json(con, store$obj_name, pkey, doc, if_match = got$etag)
    }
    if (isTRUE(put$ok)) return(invisible(length(new_keys)))
    if (!isTRUE(put$conflict)) {
      tarshare_storage_error(paste("Object store pin CAS failed for owner:", owner))
    }
    Sys.sleep(min(0.05, 0.002 * attempt))
  }
  tarshare_storage_error(paste("Object store pin CAS contention exceeded retries for owner:", owner))
}

tarshare_obj_new_run_doc <- function(key, format = "rds", parent_key = NULL,
                                     handler = NULL, payload_inline = NULL) {
  now <- tarshare_now_ms()
  list(
    key = key,
    state = "runnable",
    epoch = 0,
    lease_holder = NULL,
    lease_expires_ms = NULL,
    format = format,
    artifact_id = NULL,
    result_inline = NULL,
    handler = handler,
    payload_inline = payload_inline,
    parent_key = parent_key,
    wake_at_ms = NULL,
    wait_signal = NULL,
    error_msg = NULL,
    size_bytes = 0,
    created_ms = now,
    updated_ms = now,
    last_access_ms = now,
    events = list(),
    signals = list()
  )
}

# Normalize expired timers or expired leases on a run document before inspection/mutation.
tarshare_obj_refresh_doc <- function(doc, now) {
  if (is.null(doc)) return(NULL)
  if (identical(doc$state, "suspended") && !is.null(doc$wake_at_ms) && doc$wake_at_ms <= now) {
    doc$state <- "runnable"
    doc$wake_at_ms <- NULL
    doc$updated_ms <- now
  }
  if (identical(doc$state, "running") && !is.null(doc$lease_expires_ms) && doc$lease_expires_ms <= now) {
    doc$state <- "runnable"
    doc$lease_holder <- NULL
    doc$lease_expires_ms <- NULL
    doc$epoch <- as.numeric(doc$epoch) + 1
    doc$updated_ms <- now
  }
  doc
}

# Backend dispatcher for serverless object-store mode (local dir or S3/MinIO/R2).
tarshare_obj_call <- function(store, verb, params = list(), body = NULL) {
  con <- store$con
  ttl_ms <- as.numeric(store$lease_ttl) * 1000

  switch(verb,
    info = list(
      protocol = "tarshare.v2",
      inline_max_bytes = store$inline_max_bytes,
      obj_root = store$obj_root,
      obj_is_s3 = store$obj_is_s3
    ),

    claim = {
      key <- params$key
      owner <- params$owner
      res <- tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        if (is.null(doc)) {
          doc <- tarshare_obj_new_run_doc(key, format = params$format %||% "rds",
                                          parent_key = params$parent_key)
        } else {
          doc <- tarshare_obj_refresh_doc(doc, now)
        }
        if (identical(doc$state, "published")) {
          doc$last_access_ms <- now
          return(list(write = TRUE, doc = doc, out = list(
            state = "published", epoch = doc$epoch, artifact_id = doc$artifact_id,
            format = doc$format, result_inline = doc$result_inline, size_bytes = doc$size_bytes
          )))
        }
        if (doc$state %in% c("cancelled", "failed")) {
          return(list(write = FALSE, out = list(
            state = doc$state, epoch = doc$epoch, error_msg = doc$error_msg
          )))
        }
        if (identical(doc$state, "runnable")) {
          doc$state <- "running"
          doc$epoch <- as.numeric(doc$epoch) + 1
          doc$lease_holder <- store$client_id
          doc$lease_expires_ms <- now + ttl_ms
          doc$updated_ms <- now
          return(list(write = TRUE, doc = doc, out = list(
            state = "leased", epoch = doc$epoch, format = doc$format
          )))
        }
        # Re-entrant claim while running returns 'busy' (matching TarshareV2.tla & server.R)
        list(write = FALSE, out = list(
          state = if (identical(doc$state, "suspended")) "suspended" else "busy",
          epoch = doc$epoch, wake_at_ms = doc$wake_at_ms, wait_signal = doc$wait_signal
        ))
      })
      if (identical(res$state, "published") && !is.null(owner) && nzchar(owner)) {
        tarshare_obj_cas_pins(store, owner, function(ks) c(ks, key))
      }
      res
    },

    submit = {
      key <- params$key
      tarshare_obj_cas_run(store, key, function(doc) {
        if (is.null(doc)) {
          doc <- tarshare_obj_new_run_doc(
            key, format = params$format %||% "rds",
            parent_key = params$parent_key,
            handler = params$handler,
            payload_inline = params$payload_inline
          )
          return(list(write = TRUE, doc = doc, out = list(
            key = doc$key, state = doc$state, epoch = doc$epoch, format = doc$format,
            artifact_id = doc$artifact_id, result_inline = doc$result_inline, error_msg = doc$error_msg
          )))
        }
        list(write = FALSE, out = list(
          key = doc$key, state = doc$state, epoch = doc$epoch, format = doc$format,
          artifact_id = doc$artifact_id, result_inline = doc$result_inline, error_msg = doc$error_msg
        ))
      })
    },

    worker_next = {
      handlers <- as.character(params$handlers)
      ls_df <- tarshare_obj_ls_all(con, store$obj_name, "runs/")
      if (nrow(ls_df) == 0L) return(list(found = FALSE))
      for (rkey in ls_df$key) {
        got <- tarshare_obj_get_json(con, store$obj_name, rkey)
        if (!got$found) next
        doc <- tarshare_obj_refresh_doc(got$doc, tarshare_now_ms())
        if (!identical(doc$state, "runnable")) next
        if (is.null(doc$handler) || !(doc$handler %in% handlers)) next
        picked <- tarshare_obj_cas_run(store, doc$key, function(d) {
          now <- tarshare_now_ms()
          if (is.null(d)) return(list(write = FALSE, out = list(found = FALSE)))
          d <- tarshare_obj_refresh_doc(d, now)
          if (!identical(d$state, "runnable") || is.null(d$handler) || !(d$handler %in% handlers)) {
            return(list(write = FALSE, out = list(found = FALSE)))
          }
          d$state <- "running"
          d$epoch <- as.numeric(d$epoch) + 1
          d$lease_holder <- store$client_id
          d$lease_expires_ms <- now + ttl_ms
          d$updated_ms <- now
          list(write = TRUE, doc = d, out = list(
            found = TRUE, key = d$key, epoch = d$epoch, handler = d$handler,
            format = d$format, payload_inline = d$payload_inline
          ))
        })
        if (isTRUE(picked$found)) return(picked)
      }
      list(found = FALSE)
    },

    await = {
      key <- params$key
      owner <- params$owner
      got <- tarshare_obj_get_json(con, store$obj_name, tarshare_obj_run_key(key))
      if (!got$found) return(list(exists = FALSE, state = "empty"))
      now <- tarshare_now_ms()
      doc <- tarshare_obj_refresh_doc(got$doc, now)
      if (!identical(doc$state, got$doc$state)) {
        tarshare_obj_cas_run(store, key, function(d) {
          if (is.null(d)) return(list(write = FALSE, out = NULL))
          d2 <- tarshare_obj_refresh_doc(d, tarshare_now_ms())
          if (identical(d2$state, d$state)) return(list(write = FALSE, out = NULL))
          list(write = TRUE, doc = d2, out = NULL)
        })
      }
      if (identical(doc$state, "published") && !is.null(owner) && nzchar(owner)) {
        tarshare_obj_cas_pins(store, owner, function(ks) c(ks, key))
      }
      list(
        exists = TRUE, state = doc$state, epoch = doc$epoch, artifact_id = doc$artifact_id,
        format = doc$format, result_inline = doc$result_inline, size_bytes = doc$size_bytes,
        wake_at_ms = doc$wake_at_ms, wait_signal = doc$wait_signal, error_msg = doc$error_msg
      )
    },

    step_begin = {
      key <- params$key
      seq_i <- as.integer(params$seq)
      sname <- params$name
      epoch <- as.numeric(params$epoch)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        doc$lease_expires_ms <- now + ttl_ms
        idx <- which(vapply(doc$events, function(e) as.integer(e$seq) == seq_i, logical(1L)))
        if (length(idx) > 0L) {
          ev <- doc$events[[idx[[1L]]]]
          if (!identical(ev$name, sname)) {
            tarshare_abort("tarshare_replay_mismatch",
                           sprintf("Step %d expected '%s' but got '%s'", seq_i, ev$name, sname))
          }
          if (identical(ev$state, "completed")) {
            return(list(write = FALSE, out = ev))
          }
          ev$attempts <- as.integer(ev$attempts %||% 0L) + 1L
          ev$updated_ms <- now
          doc$events[[idx[[1L]]]] <- ev
          doc$updated_ms <- now
          return(list(write = TRUE, doc = doc, out = ev))
        }
        ev <- list(
          key = key, seq = seq_i, name = sname, state = "started",
          format = params$format %||% "rds", artifact_id = NULL,
          value_inline = NULL, attempts = 1L, error_msg = NULL, updated_ms = now
        )
        doc$events[[length(doc$events) + 1L]] <- ev
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = ev)
      })
    },

    step_commit = {
      key <- params$key
      seq_i <- as.integer(params$seq)
      epoch <- as.numeric(params$epoch)
      has_inline <- !is.null(params$value_inline) && nzchar(params$value_inline)
      if (!has_inline) {
        if (is.null(params$artifact_id) || !tarshare_obj_blob_exists(con, store$obj_name, params$artifact_id)) {
          tarshare_storage_error(paste("Step artifact missing in object store:", params$artifact_id))
        }
      }
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        doc$lease_expires_ms <- now + ttl_ms
        idx <- which(vapply(doc$events, function(e) as.integer(e$seq) == seq_i, logical(1L)))
        if (length(idx) == 0L) {
          tarshare_storage_error(paste("Step was not started before commit:", seq_i))
        }
        ev <- doc$events[[idx[[1L]]]]
        if (identical(ev$state, "completed")) {
          return(list(write = FALSE, out = ev))
        }
        ev$state <- "completed"
        ev$format <- params$format %||% "rds"
        ev$artifact_id <- if (!is.null(params$artifact_id) && nzchar(params$artifact_id)) params$artifact_id else NULL
        ev$value_inline <- if (has_inline) params$value_inline else NULL
        ev$error_msg <- NULL
        ev$updated_ms <- now
        doc$events[[idx[[1L]]]] <- ev
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = ev)
      })
    },

    step_sleep = {
      key <- params$key
      seq_i <- as.integer(params$seq)
      sname <- params$name
      epoch <- as.numeric(params$epoch)
      sleep_ms <- as.numeric(params$sleep_ms %||% 0)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        idx <- which(vapply(doc$events, function(e) as.integer(e$seq) == seq_i, logical(1L)))
        wrote <- FALSE
        if (length(idx) > 0L) {
          ev <- doc$events[[idx[[1L]]]]
          if (!identical(ev$name, sname)) {
            tarshare_abort("tarshare_replay_mismatch",
                           sprintf("Step %d expected '%s' but got '%s'", seq_i, ev$name, sname))
          }
          wake_ms <- as.numeric(ev$value_inline)
        } else {
          wake_ms <- now + sleep_ms
          ev <- list(
            key = key, seq = seq_i, name = sname, state = "completed",
            format = "timer", artifact_id = NULL,
            value_inline = format(round(wake_ms), scientific = FALSE),
            attempts = 1L, error_msg = NULL, updated_ms = now
          )
          doc$events[[length(doc$events) + 1L]] <- ev
          doc$updated_ms <- now
          wrote <- TRUE
        }
        if (now < wake_ms) {
          doc$state <- "suspended"
          doc$lease_holder <- NULL
          doc$lease_expires_ms <- NULL
          doc$epoch <- as.numeric(doc$epoch) + 1
          doc$wake_at_ms <- wake_ms
          doc$wait_signal <- NULL
          doc$updated_ms <- now
          return(list(write = TRUE, doc = doc, out = list(status = "suspended", wake_at_ms = wake_ms)))
        }
        list(write = wrote, doc = doc, out = list(status = "awake", wake_at_ms = wake_ms))
      })
    },

    step_wait_signal = {
      key <- params$key
      seq_i <- as.integer(params$seq)
      step_name <- params$step_name
      sig_name <- params$signal_name
      epoch <- as.numeric(params$epoch)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        idx <- which(vapply(doc$events, function(e) as.integer(e$seq) == seq_i, logical(1L)))
        if (length(idx) > 0L) {
          ev <- doc$events[[idx[[1L]]]]
          if (!identical(ev$name, step_name)) {
            tarshare_abort("tarshare_replay_mismatch",
                           sprintf("Step %d expected '%s' but got '%s'", seq_i, ev$name, step_name))
          }
          if (identical(ev$state, "completed")) {
            return(list(write = FALSE, out = list(
              status = "completed", artifact_id = ev$artifact_id, value_inline = ev$value_inline
            )))
          }
          ev$attempts <- as.integer(ev$attempts %||% 0L) + 1L
          ev$updated_ms <- now
          ev_idx <- idx[[1L]]
        } else {
          ev <- list(
            key = key, seq = seq_i, name = step_name, state = "started",
            format = "rds", artifact_id = NULL, value_inline = NULL,
            attempts = 1L, error_msg = NULL, updated_ms = now
          )
          ev_idx <- length(doc$events) + 1L
        }

        # Atomically check & consume oldest unconsumed signal OR suspend!
        sig_idx <- NA_integer_
        for (i in seq_along(doc$signals)) {
          s <- doc$signals[[i]]
          if (identical(s$name, sig_name) && !isTRUE(s$consumed)) {
            sig_idx <- i
            break
          }
        }
        if (!is.na(sig_idx)) {
          s <- doc$signals[[sig_idx]]
          doc$signals[[sig_idx]]$consumed <- TRUE
          ev$state <- "completed"
          ev$artifact_id <- s$artifact_id
          ev$value_inline <- s$payload_inline
          ev$updated_ms <- now
          doc$events[[ev_idx]] <- ev
          doc$lease_expires_ms <- now + ttl_ms
          doc$updated_ms <- now
          return(list(write = TRUE, doc = doc, out = list(
            status = "completed", artifact_id = ev$artifact_id, value_inline = ev$value_inline
          )))
        }

        doc$events[[ev_idx]] <- ev
        doc$state <- "suspended"
        doc$lease_holder <- NULL
        doc$lease_expires_ms <- NULL
        doc$epoch <- as.numeric(doc$epoch) + 1
        doc$wake_at_ms <- NULL
        doc$wait_signal <- sig_name
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = list(status = "suspended"))
      })
    },

    suspend = {
      key <- params$key
      epoch <- as.numeric(params$epoch)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        doc$state <- "suspended"
        doc$lease_holder <- NULL
        doc$lease_expires_ms <- NULL
        doc$epoch <- as.numeric(doc$epoch) + 1
        doc$wake_at_ms <- if (!is.null(params$wake_at_ms)) as.numeric(params$wake_at_ms) else NULL
        doc$wait_signal <- if (!is.null(params$wait_signal) && nzchar(params$wait_signal)) params$wait_signal else NULL
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = list(suspended = TRUE))
      })
    },

    signal = {
      key <- params$key
      sig_name <- params$name
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        if (is.null(doc)) {
          doc <- tarshare_obj_new_run_doc(key)
        }
        next_seq <- length(doc$signals) + 1L
        doc$signals[[next_seq]] <- list(
          name = sig_name, seq = next_seq,
          payload_inline = params$payload_inline,
          artifact_id = params$artifact_id,
          consumed = FALSE, created_ms = now
        )
        if (identical(doc$state, "suspended") &&
            (is.null(doc$wait_signal) || identical(doc$wait_signal, sig_name))) {
          doc$state <- "runnable"
          doc$wait_signal <- NULL
          doc$wake_at_ms <- NULL
        }
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = list(ok = TRUE))
      })
    },

    abandon = {
      key <- params$key
      epoch <- as.numeric(params$epoch)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          return(list(write = FALSE, out = list(ok = FALSE)))
        }
        doc$state <- "runnable"
        doc$lease_holder <- NULL
        doc$lease_expires_ms <- NULL
        doc$epoch <- as.numeric(doc$epoch) + 1
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = list(ok = TRUE))
      })
    },

    cancel = {
      key <- params$key
      cascade <- isTRUE(params$cascade %||% TRUE)
      cancel_one <- function(k) {
        tarshare_obj_cas_run(store, k, function(doc) {
          now <- tarshare_now_ms()
          if (is.null(doc)) return(list(write = FALSE, out = list(key = k, state = "empty", epoch = 0)))
          doc <- tarshare_obj_refresh_doc(doc, now)
          if (doc$state %in% c("runnable", "running", "suspended")) {
            doc$state <- "cancelled"
            doc$lease_holder <- NULL
            doc$lease_expires_ms <- NULL
            doc$wake_at_ms <- NULL
            doc$wait_signal <- NULL
            doc$epoch <- as.numeric(doc$epoch) + 1
            doc$updated_ms <- now
            return(list(write = TRUE, doc = doc, out = list(key = k, state = "cancelled", epoch = doc$epoch)))
          }
          list(write = FALSE, out = list(key = k, state = doc$state, epoch = doc$epoch))
        })
      }
      res <- cancel_one(key)
      if (cascade) {
        ls_df <- tarshare_obj_ls_all(con, store$obj_name, "runs/")
        parent_set <- key
        repeat {
          added <- character()
          for (rk in ls_df$key) {
            g <- tarshare_obj_get_json(con, store$obj_name, rk)
            if (g$found && !is.null(g$doc$parent_key) &&
                g$doc$parent_key %in% parent_set && !(g$doc$key %in% parent_set)) {
              cancel_one(g$doc$key)
              added <- c(added, g$doc$key)
            }
          }
          if (length(added) == 0L) break
          parent_set <- c(parent_set, added)
        }
      }
      res
    },

    fail = {
      key <- params$key
      epoch <- as.numeric(params$epoch)
      tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc) || !identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        doc$state <- "failed"
        doc$lease_holder <- NULL
        doc$lease_expires_ms <- NULL
        doc$epoch <- as.numeric(doc$epoch) + 1
        doc$error_msg <- params$error_msg
        doc$updated_ms <- now
        list(write = TRUE, doc = doc, out = list(failed = TRUE))
      })
    },

    publish = {
      key <- params$key
      epoch <- as.numeric(params$epoch)
      owner <- params$owner
      has_inline <- !is.null(params$result_inline) && nzchar(params$result_inline)
      if (!has_inline) {
        if (is.null(params$artifact_id) || !tarshare_obj_blob_exists(con, store$obj_name, params$artifact_id)) {
          tarshare_storage_error(paste("Artifact missing in object store before publish:", params$artifact_id))
        }
      }
      res <- tarshare_obj_cas_run(store, key, function(doc) {
        now <- tarshare_now_ms()
        doc <- tarshare_obj_refresh_doc(doc, now)
        if (is.null(doc)) tarshare_storage_error(paste("Cannot publish unknown run:", key))
        if (identical(doc$state, "cancelled")) {
          tarshare_abort("tarshare_cancelled", paste("Run was cancelled:", key))
        }
        if (identical(doc$state, "published")) {
          doc$last_access_ms <- now
          return(list(write = TRUE, doc = doc, out = list(
            state = "published",
            won = identical(doc$artifact_id, params$artifact_id),
            artifact_id = doc$artifact_id, format = doc$format,
            result_inline = doc$result_inline, size_bytes = doc$size_bytes
          )))
        }
        if (!identical(doc$state, "running") ||
            !identical(doc$lease_holder, store$client_id) || as.numeric(doc$epoch) != epoch) {
          tarshare_abort("tarshare_epoch_lost", paste("Lease or epoch no longer valid for", key))
        }
        doc$state <- "published"
        doc$epoch <- as.numeric(doc$epoch) + 1
        doc$lease_holder <- NULL
        doc$lease_expires_ms <- NULL
        doc$artifact_id <- if (!is.null(params$artifact_id) && nzchar(params$artifact_id)) params$artifact_id else NULL
        doc$format <- params$format %||% "rds"
        doc$result_inline <- if (has_inline) params$result_inline else NULL
        doc$size_bytes <- as.numeric(params$size_bytes %||% 0)
        doc$wake_at_ms <- NULL
        doc$wait_signal <- NULL
        doc$error_msg <- NULL
        doc$events <- list()
        doc$signals <- list()
        doc$updated_ms <- now
        doc$last_access_ms <- now
        list(write = TRUE, doc = doc, out = list(
          state = "published", won = TRUE,
          artifact_id = doc$artifact_id, format = doc$format,
          result_inline = doc$result_inline, size_bytes = doc$size_bytes
        ))
      })
      if (!is.null(owner) && nzchar(owner)) {
        tarshare_obj_cas_pins(store, owner, function(ks) c(ks, key))
      }
      res
    },

    list_runs = {
      now <- tarshare_now_ms()
      ls_df <- tarshare_obj_ls_all(con, store$obj_name, "runs/")
      out <- list()
      for (rk in ls_df$key) {
        g <- tarshare_obj_get_json(con, store$obj_name, rk)
        if (!g$found) next
        d <- tarshare_obj_refresh_doc(g$doc, now)
        if (!is.null(params$state) && nzchar(params$state) && !identical(d$state, params$state)) next
        d$events <- NULL
        d$signals <- NULL
        d$result_inline <- NULL
        d$payload_inline <- NULL
        out[[length(out) + 1L]] <- d
      }
      out
    },

    list_events = {
      g <- tarshare_obj_get_json(con, store$obj_name, tarshare_obj_run_key(params$key))
      if (!g$found || !is.list(g$doc$events)) return(list())
      lapply(g$doc$events, function(e) {
        e$value_inline <- NULL
        e
      })
    },

    retain = {
      want <- unique(as.character(params$keys))
      pub_keys <- character()
      for (k in want) {
        g <- tarshare_obj_get_json(con, store$obj_name, tarshare_obj_run_key(k))
        if (g$found && identical(g$doc$state, "published")) pub_keys <- c(pub_keys, k)
      }
      if (length(pub_keys) > 0L) {
        tarshare_obj_cas_pins(store, params$owner, function(ks) c(ks, pub_keys))
      }
      list(ok = TRUE)
    },

    release = {
      drop_keys <- params$keys
      if (is.null(drop_keys)) {
        pkey <- tarshare_obj_pin_key(params$owner)
        DBI::dbGetQuery(con, "SELECT ducknng_obj_delete(?, ?) AS r", params = list(store$obj_name, pkey))
      } else {
        tarshare_obj_cas_pins(store, params$owner, function(ks) setdiff(ks, as.character(drop_keys)))
      }
      list(ok = TRUE)
    },

    sync_pins = {
      want <- as.character(params$keys)
      keep <- character()
      for (k in unique(want)) {
        g <- tarshare_obj_get_json(con, store$obj_name, tarshare_obj_run_key(k))
        if (g$found && identical(g$doc$state, "published")) keep <- c(keep, k)
      }
      n <- tarshare_obj_cas_pins(store, params$owner, function(ks) keep)
      list(pinned = n)
    },

    collect = {
      now <- tarshare_now_ms()
      dry_run <- isTRUE(params$dry_run)
      max_age_ms <- if (!is.null(params$max_age_ms)) as.numeric(params$max_age_ms) else Inf
      max_bytes <- if (!is.null(params$max_bytes)) as.numeric(params$max_bytes) else Inf
      run_ttl_ms <- if (!is.null(params$run_ttl_ms)) as.numeric(params$run_ttl_ms) else Inf
      grace_ms <- if (!is.null(params$grace_ms)) as.numeric(params$grace_ms) else 0

      # 1. Scan runs FIRST, then pins (so concurrent pin+publish cannot be missed!)
      run_df <- tarshare_obj_ls_all(con, store$obj_name, "runs/")
      run_entries <- list()
      for (rk in run_df$key) {
        g <- tarshare_obj_get_json(con, store$obj_name, rk)
        if (g$found) {
          run_entries[[length(run_entries) + 1L]] <- list(
            rkey = rk, etag = g$etag, doc = tarshare_obj_refresh_doc(g$doc, now)
          )
        }
      }

      pin_df <- tarshare_obj_ls_all(con, store$obj_name, "pins/")
      pinned <- character()
      for (pk in pin_df$key) {
        g <- tarshare_obj_get_json(con, store$obj_name, pk)
        if (g$found && is.list(g$doc$keys)) {
          pinned <- c(pinned, unlist(g$doc$keys, use.names = FALSE))
        }
      }
      pinned <- unique(pinned)

      # 2. Classify runs
      unpinned_pub <- list()
      evict_pub <- list()
      evict_open <- list()
      surviving_docs <- list()

      for (entry in run_entries) {
        d <- entry$doc
        if (identical(d$state, "published")) {
          if (d$key %in% pinned) {
            surviving_docs[[length(surviving_docs) + 1L]] <- d
          } else {
            unpinned_pub[[length(unpinned_pub) + 1L]] <- entry
          }
        } else if (d$state %in% c("runnable", "suspended", "cancelled", "failed") &&
                   is.finite(run_ttl_ms) && (now - as.numeric(d$updated_ms %||% 0)) >= run_ttl_ms) {
          evict_open[[length(evict_open) + 1L]] <- entry
        } else {
          surviving_docs[[length(surviving_docs) + 1L]] <- d
        }
      }

      # Apply LRU + max_age to unpinned published runs
      if (length(unpinned_pub) > 0L) {
        ord <- order(vapply(unpinned_pub, function(x) as.numeric(x$doc$last_access_ms %||% 0), numeric(1L)),
                     decreasing = TRUE)
        unpinned_pub <- unpinned_pub[ord]
        cum <- 0
        for (item in unpinned_pub) {
          age <- now - as.numeric(item$doc$last_access_ms %||% 0)
          sz <- as.numeric(item$doc$size_bytes %||% 0)
          cum <- cum + sz
          if ((is.finite(max_age_ms) && age >= max_age_ms) || (is.finite(max_bytes) && cum > max_bytes)) {
            evict_pub[[length(evict_pub) + 1L]] <- item
          } else {
            surviving_docs[[length(surviving_docs) + 1L]] <- item$doc
          }
        }
      }

      actual_evict_pub <- 0L
      actual_evict_open <- 0L
      if (!dry_run) {
        for (item in evict_pub) {
          del <- tryCatch(
            DBI::dbGetQuery(con, "SELECT ducknng_obj_delete(?, ?, ?) AS r",
                            params = list(store$obj_name, item$rkey, item$etag))$r,
            error = function(e) list(deleted = FALSE)
          )
          if (isTRUE(del$deleted)) {
            actual_evict_pub <- actual_evict_pub + 1L
          } else {
            # ETag changed concurrently -> keep run's blobs protected!
            surviving_docs[[length(surviving_docs) + 1L]] <- item$doc
          }
        }
        for (item in evict_open) {
          del <- tryCatch(
            DBI::dbGetQuery(con, "SELECT ducknng_obj_delete(?, ?, ?) AS r",
                            params = list(store$obj_name, item$rkey, item$etag))$r,
            error = function(e) list(deleted = FALSE)
          )
          if (isTRUE(del$deleted)) {
            actual_evict_open <- actual_evict_open + 1L
          } else {
            surviving_docs[[length(surviving_docs) + 1L]] <- item$doc
          }
        }
      } else {
        actual_evict_pub <- length(evict_pub)
        actual_evict_open <- length(evict_open)
      }

      # 3. Collect all surviving artifact references
      live_ids <- character()
      retained_pub <- 0L
      retained_bytes <- 0
      for (d in surviving_docs) {
        if (identical(d$state, "published")) {
          retained_pub <- retained_pub + 1L
          retained_bytes <- retained_bytes + as.numeric(d$size_bytes %||% 0)
        }
        if (!is.null(d$artifact_id) && nzchar(d$artifact_id)) live_ids <- c(live_ids, d$artifact_id)
        for (ev in d$events) {
          if (!is.null(ev$artifact_id) && nzchar(ev$artifact_id)) live_ids <- c(live_ids, ev$artifact_id)
        }
        for (sg in d$signals) {
          if (!is.null(sg$artifact_id) && nzchar(sg$artifact_id)) live_ids <- c(live_ids, sg$artifact_id)
        }
      }
      live_ids <- unique(live_ids)

      # 4. Sweep unreferenced blobs via ducknng_obj_delete (respecting grace_ms)
      blob_df <- tarshare_obj_ls_all(con, store$obj_name, "blobs/")
      del_arts <- 0L
      freed_bytes <- 0
      if (nrow(blob_df) > 0L) {
        for (i in seq_len(nrow(blob_df))) {
          bk <- blob_df$key[[i]]
          aid <- basename(bk)
          mt <- as.numeric(blob_df$mtime_ms[[i]])
          if (grace_ms > 0 && is.finite(mt) && mt > 0 && (now - mt) < grace_ms) next
          if (!(aid %in% live_ids)) {
            if (dry_run) {
              del_arts <- del_arts + 1L
              freed_bytes <- freed_bytes + as.numeric(blob_df$size[[i]])
            } else {
              del <- tryCatch(
                DBI::dbGetQuery(con, "SELECT ducknng_obj_delete(?, ?) AS r",
                                params = list(store$obj_name, bk))$r,
                error = function(e) list(deleted = FALSE)
              )
              if (isTRUE(del$deleted)) {
                del_arts <- del_arts + 1L
                freed_bytes <- freed_bytes + as.numeric(blob_df$size[[i]])
              }
            }
          }
        }
      }

      list(
        evicted_runs = actual_evict_pub,
        reaped_open_runs = actual_evict_open,
        deleted_artifacts = del_arts,
        freed_bytes = freed_bytes,
        retained_runs = retained_pub,
        retained_bytes = retained_bytes,
        dry_run = dry_run
      )
    },

    tarshare_storage_error(paste("Unknown object-store verb:", verb))
  )
}

`%||%` <- function(a, b) if (!is.null(a)) a else b
