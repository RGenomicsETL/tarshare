#' Compute a content-addressed key for an R expression
#'
#' Hashes the normalized expression AST, bound inputs, helper closures, package
#' identities, execution context, output format, and RNG seed into a 64-character
#' lowercase SHA-256 key.
#'
#' When `inputs` is provided, its named values are bound explicitly into the
#' evaluation scope so non-standard evaluation expressions (such as
#' `subset(df, x > 2)` or `lm(y ~ x, data = df)`) never fail static global
#' analysis. Under `profile = "portable"` (the default), explicit `inputs` names
#' are alpha-normalized by order of first appearance in `expr`, so renaming a
#' local input variable does not change the key.
#'
#' @param expr An unevaluated R expression (captured via `substitute()`).
#' @param env Evaluation environment used to resolve free variables and helper
#'   functions not supplied in `inputs`.
#' @param inputs Optional named list of explicit input values bound for `expr`.
#' @param format Result format: `"rds"` (default) or `"file"`.
#' @param seed Optional single integer seed; `NULL` uses a deterministic seed
#'   derived from the key itself.
#' @param context Optional [tarshare_context()] object; `NULL` creates a default
#'   context for `profile`.
#' @param profile Either `"portable"` (default) or `"strict"`.
#' @return A 64-character SHA-256 hex string.
#' @export
tarshare_key <- function(expr, env = parent.frame(), inputs = NULL,
                         format = c("rds", "file"), seed = NULL,
                         context = NULL, profile = c("portable", "strict")) {
  expr_sub <- substitute(expr)
  tarshare_key_expr(
    expr = expr_sub, env = env, inputs = inputs,
    format = format, seed = seed, context = context, profile = profile
  )
}

tarshare_key_expr <- function(expr, env = parent.frame(), inputs = NULL,
                              format = c("rds", "file"), seed = NULL,
                              context = NULL, profile = c("portable", "strict")) {
  format <- match.arg(format)
  profile <- match.arg(profile)
  if (is.null(context)) {
    context <- tarshare_context(profile = profile)
  } else if (!inherits(context, "tarshare_context")) {
    stop("context must be NULL or a tarshare_context() object.", call. = FALSE)
  }
  if (!is.null(seed)) {
    seed <- tarshare_count(seed, "seed", min = 0L)
  }
  if (!is.null(inputs)) {
    if (!is.list(inputs)) stop("inputs must be NULL or a named list.", call. = FALSE)
    if (length(inputs) > 0L) {
      nms <- names(inputs)
      if (is.null(nms) || anyNA(nms) || any(!nzchar(nms)) || anyDuplicated(nms)) {
        stop("inputs must have unique nonempty names.", call. = FALSE)
      }
    }
  }

  clean_ast <- tarshare_strip_srcref(expr)
  input_names <- if (is.null(inputs)) character() else names(inputs)

  # Alpha-normalize explicit `inputs` symbols under portable profile so
  # `tarshare_run(x + 1, inputs = list(x = 5))` and `tarshare_run(a + 1, inputs = list(a = 5))`
  # produce the exact same key.
  alpha_map <- character()
  if (profile == "portable" && length(input_names) > 0L) {
    order_seen <- tarshare_ast_symbol_order(clean_ast, input_names)
    unused <- sort(setdiff(input_names, order_seen))
    ordered <- c(order_seen, unused)
    canonical <- paste0(".__ts_in_", seq_along(ordered))
    alpha_map <- stats::setNames(canonical, ordered)
    clean_ast <- tarshare_alpha_rename(clean_ast, alpha_map)
  }

  # Fingerprint explicit inputs
  input_fps <- list()
  pkg_set <- new.env(parent = emptyenv())
  seen_fns <- new.env(parent = emptyenv())

  if (length(input_names) > 0L) {
    if (length(alpha_map) > 0L) {
      for (nm in names(alpha_map)) {
        canon_nm <- unname(alpha_map[[nm]])
        input_fps[[canon_nm]] <- tarshare_fingerprint_value(inputs[[nm]], pkg_set, seen_fns)
      }
    } else {
      for (nm in sort(input_names)) {
        input_fps[[nm]] <- tarshare_fingerprint_value(inputs[[nm]], pkg_set, seen_fns)
      }
    }
  }

  # Inspect free variables in expr that are NOT in explicit `inputs` and ARE bound in `env`.
  # Unbound symbols (e.g. NSE column names like `subset(df, x > 2)`) are left to AST text.
  free_syms <- tarshare_find_free_globals(clean_ast, exclude = c(input_names, unname(alpha_map)))
  bound_fps <- list()
  for (sym in sort(free_syms)) {
    found <- tarshare_lookup_binding(sym, env)
    if (is.null(found)) next
    if (!is.null(found$namespace)) {
      pkg_set[[found$namespace]] <- as.character(utils::packageVersion(found$namespace))
    } else {
      bound_fps[[sym]] <- tarshare_fingerprint_value(found$value, pkg_set, seen_fns)
    }
  }

  # Include any packages referenced via `pkg::fn` or `pkg:::fn` in the AST
  ns_refs <- tarshare_ast_ns_refs(clean_ast)
  for (pkg in ns_refs) {
    if (requireNamespace(pkg, quietly = TRUE)) {
      pkg_set[[pkg]] <- as.character(utils::packageVersion(pkg))
    }
  }

  auto_pkgs <- sort(ls(pkg_set, all.names = TRUE))
  auto_pkg_versions <- if (length(auto_pkgs) > 0L) {
    stats::setNames(vapply(auto_pkgs, function(p) pkg_set[[p]], character(1L)), auto_pkgs)
  } else {
    character()
  }

  payload <- list(
    schema = "tarshare.key.v2",
    profile = profile,
    format = format,
    seed = seed,
    ast = deparse(clean_ast, width.cutoff = 500L),
    inputs = input_fps,
    globals = bound_fps,
    packages = auto_pkg_versions,
    context = unclass(context)
  )
  digest::digest(payload, algo = "sha256")
}

# Derive a deterministic 31-bit integer RNG seed from a key string.
tarshare_seed_from_key <- function(key, explicit_seed = NULL) {
  if (!is.null(explicit_seed)) return(as.integer(explicit_seed))
  hex8 <- substr(key, 1L, 8L)
  val <- strtoi(substr(hex8, 1L, 7L), base = 16L)
  if (is.na(val) || val == 0L) 1L else as.integer(val)
}

# Strip srcref / srcfile attributes recursively so formatting/line numbers never change keys.
tarshare_strip_srcref <- function(x) {
  if (is.null(x) || is.symbol(x) || is.atomic(x)) return(x)
  if (is.function(x)) {
    attr(x, "srcref") <- NULL
    body(x) <- tarshare_strip_srcref(body(x))
    formals(x) <- tarshare_strip_srcref(formals(x))
    return(x)
  }
  if (is.call(x) || is.pairlist(x) || is.expression(x)) {
    attr(x, "srcref") <- NULL
    attr(x, "wholeSrcref") <- NULL
    attr(x, "srcfile") <- NULL
    for (i in seq_along(x)) {
      if (!is.null(x[[i]])) {
        x[[i]] <- tarshare_strip_srcref(x[[i]])
      }
    }
  }
  x
}

# Collect order of first appearance of target input symbols in AST.
tarshare_ast_symbol_order <- function(node, targets) {
  seen <- character()
  walk <- function(x) {
    if (is.symbol(x)) {
      nm <- as.character(x)
      if (nm %in% targets && !(nm %in% seen)) seen <<- c(seen, nm)
      return(invisible(NULL))
    }
    if (is.call(x)) {
      # Skip `$` / `@` RHS field name and `function` formal parameter names
      head_sym <- if (is.symbol(x[[1L]])) as.character(x[[1L]]) else ""
      if (head_sym %in% c("$", "@")) {
        walk(x[[2L]])
        return(invisible(NULL))
      }
      if (head_sym == "function" && length(x) >= 3L) {
        shadow <- names(x[[2L]])
        old_targets <- targets
        targets <<- setdiff(targets, shadow)
        on.exit(targets <<- old_targets, add = TRUE)
        walk(x[[3L]])
        return(invisible(NULL))
      }
      for (i in seq_along(x)) walk(x[[i]])
    } else if (is.pairlist(x) || is.expression(x)) {
      for (i in seq_along(x)) walk(x[[i]])
    }
  }
  walk(node)
  seen
}

# Alpha-rename explicit input symbols in AST while respecting `$`, `@`, and local lambdas.
tarshare_alpha_rename <- function(node, mapping) {
  if (length(mapping) == 0L) return(node)
  if (is.symbol(node)) {
    nm <- as.character(node)
    if (nm %in% names(mapping)) return(as.name(mapping[[nm]]))
    return(node)
  }
  if (is.call(node)) {
    head_sym <- if (is.symbol(node[[1L]])) as.character(node[[1L]]) else ""
    if (head_sym %in% c("$", "@")) {
      node[[2L]] <- tarshare_alpha_rename(node[[2L]], mapping)
      return(node)
    }
    if (head_sym == "function" && length(node) >= 3L) {
      shadow <- names(node[[2L]])
      sub_map <- mapping[setdiff(names(mapping), shadow)]
      node[[3L]] <- tarshare_alpha_rename(node[[3L]], sub_map)
      return(node)
    }
    if (head_sym %in% c("~")) {
      # Inside formulas, rename only mapped input symbols (leave unmapped columns intact)
      for (i in seq_along(node)) {
        if (!is.null(node[[i]])) node[[i]] <- tarshare_alpha_rename(node[[i]], mapping)
      }
      return(node)
    }
    for (i in seq_along(node)) {
      if (!is.null(node[[i]])) node[[i]] <- tarshare_alpha_rename(node[[i]], mapping)
    }
  } else if (is.pairlist(node) || is.expression(node)) {
    for (i in seq_along(node)) {
      if (!is.null(node[[i]])) node[[i]] <- tarshare_alpha_rename(node[[i]], mapping)
    }
  }
  node
}

# Extract referenced namespaces from `pkg::fn` / `pkg:::fn`.
tarshare_ast_ns_refs <- function(node) {
  pkgs <- character()
  walk <- function(x) {
    if (is.call(x)) {
      head_sym <- if (is.symbol(x[[1L]])) as.character(x[[1L]]) else ""
      if (head_sym %in% c("::", ":::") && length(x) >= 2L) {
        pkgs <<- c(pkgs, as.character(x[[2L]]))
        return(invisible(NULL))
      }
      for (i in seq_along(x)) walk(x[[i]])
    } else if (is.pairlist(x) || is.expression(x)) {
      for (i in seq_along(x)) walk(x[[i]])
    }
  }
  walk(node)
  unique(pkgs)
}

# Find free global symbols in an expression using codetools safely.
tarshare_find_free_globals <- function(expr, exclude = character()) {
  fn <- function() NULL
  body(fn) <- expr
  environment(fn) <- emptyenv()
  syms <- tryCatch(
    codetools::findGlobals(fn, merge = TRUE),
    error = function(e) character()
  )
  setdiff(syms, c(exclude, "{", "(", "<-", "=", "<<-", "->", "function", "if",
                  "else", "for", "while", "repeat", "in", "next", "break",
                  "return", "::", ":::", "$", "@", "~", "[", "[[", ":",
                  "tarshare_step", "tarshare_step_retrying", "tarshare_sleep",
                  "tarshare_wait_signal"))
}

# Look up a symbol across `env` up to baseenv, distinguishing user bindings from package namespaces.
tarshare_lookup_binding <- function(sym, env) {
  cur <- env
  while (!is.null(cur) && !identical(cur, emptyenv())) {
    if (identical(cur, baseenv())) {
      if (exists(sym, envir = cur, inherits = FALSE)) {
        return(list(namespace = "base"))
      }
      return(NULL)
    }
    if (isNamespace(cur)) {
      if (exists(sym, envir = cur, inherits = FALSE)) {
        return(list(namespace = getNamespaceName(cur)))
      }
    }
    nm <- environmentName(cur)
    if (startsWith(nm, "package:")) {
      if (exists(sym, envir = cur, inherits = FALSE)) {
        return(list(namespace = sub("^package:", "", nm)))
      }
    }
    if (exists(sym, envir = cur, inherits = FALSE)) {
      val <- get(sym, envir = cur, inherits = FALSE)
      if (is.function(val)) {
        fenv <- environment(val)
        if (!is.null(fenv) && isNamespace(fenv)) {
          return(list(namespace = getNamespaceName(fenv)))
        }
        if (is.primitive(val)) {
          return(list(namespace = "base"))
        }
      }
      return(list(namespace = NULL, value = val))
    }
    cur <- parent.env(cur)
  }
  NULL
}

# Canonical content fingerprint of any R value (files, closures, data.table, models, values).
tarshare_fingerprint_value <- function(val, pkg_set, seen_fns) {
  if (inherits(val, "tarshare_file")) {
    return(list(
      kind = "tarshare_file",
      ids = unname(tarshare_file_ids(val)),
      roles = names(val)
    ))
  }
  if (is.function(val)) {
    if (is.primitive(val)) {
      pkg_set[["base"]] <- as.character(utils::packageVersion("base"))
      return(list(kind = "primitive", def = deparse(val)))
    }
    fenv <- environment(val)
    if (!is.null(fenv) && isNamespace(fenv)) {
      pkg <- getNamespaceName(fenv)
      pkg_set[[pkg]] <- as.character(utils::packageVersion(pkg))
      return(list(kind = "namespace_fn", pkg = pkg, formals = deparse(formals(val))))
    }
    clean_fn <- tarshare_strip_srcref(val)
    src <- paste(deparse(clean_fn, width.cutoff = 500L), collapse = "\n")
    fid <- digest::digest(src, algo = "sha256")
    if (exists(fid, envir = seen_fns, inherits = FALSE)) {
      return(list(kind = "closure_ref", id = fid))
    }
    assign(fid, TRUE, envir = seen_fns)
    # Capture transitive free variables of helper closure
    c_globals <- tryCatch(codetools::findGlobals(clean_fn, merge = TRUE), error = function(e) character())
    c_fps <- list()
    for (g in sort(c_globals)) {
      if (g %in% c("tarshare_step", "tarshare_step_retrying", "tarshare_sleep", "tarshare_wait_signal")) next
      hit <- tarshare_lookup_binding(g, fenv)
      if (is.null(hit)) next
      if (!is.null(hit$namespace)) {
        pkg_set[[hit$namespace]] <- as.character(utils::packageVersion(hit$namespace))
      } else {
        c_fps[[g]] <- tarshare_fingerprint_value(hit$value, pkg_set, seen_fns)
      }
    }
    return(list(kind = "closure", id = fid, code = src, captures = c_fps))
  }
  # Check nested lists for tarshare_file or closures
  if (is.list(val) && !is.data.frame(val) && !inherits(val, c("lm", "glm", "ggplot", "terms"))) {
    has_special <- any(vapply(val, function(el) {
      inherits(el, "tarshare_file") || is.function(el) ||
        (is.list(el) && !is.data.frame(el))
    }, logical(1L)))
    if (has_special) {
      return(list(
        kind = "list",
        names = names(val),
        class = class(val),
        items = lapply(val, tarshare_fingerprint_value, pkg_set = pkg_set, seen_fns = seen_fns)
      ))
    }
  }
  clean <- tarshare_sanitize_value(val, for_fingerprint = TRUE)
  list(kind = "value", sha256 = digest::digest(clean, algo = "sha256"))
}
