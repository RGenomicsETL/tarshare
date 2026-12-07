# Generate man/figures/logo.svg and man/figures/logo.png.
# Run from the package root: Rscript man/figures/logo.R
#
# Two targets pipelines converge on one shared computation key (the duck) above
# durable storage strata, where one highlighted result is computed once, kept,
# and reused by both.

set.seed(11)

bg_top <- "#212e54"
bg_bot <- "#10172b"
border <- "#ffdf00"
inner_line <- "#334675"
teal <- "#4fd1c5"
amber <- "#ffd166"
duck_fill <- "#ffdf00"
bill_fill <- "#ff8a1f"
accent <- "#ff5a36"
ink_dark <- "#10172b"
strata_hi <- "#4a6594"
strata_lo <- "#2e4166"
mono <- "'DejaVu Sans Mono', 'Menlo', 'Consolas', monospace"
sans <- "'DejaVu Sans', 'Helvetica Neue', Arial, sans-serif"

capsule <- function(x0, x1, y, h, fill, opacity = 1) {
  sprintf(
    '<rect x="%.1f" y="%.1f" width="%.1f" height="%.2f" rx="%.2f" fill="%s" fill-opacity="%.2f"/>',
    x0, y - h / 2, x1 - x0, h, h / 2, fill, opacity
  )
}

target_node <- function(cx, cy, r, color) {
  c(
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="%s" stroke="%s" stroke-width="2.8"/>',
            cx, cy, r, bg_bot, color),
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="none" stroke="%s" stroke-width="2.4" stroke-opacity="0.9"/>',
            cx, cy, r * 0.60, color),
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="%s"/>',
            cx, cy, r * 0.26, color)
  )
}

pill_label <- function(cx, cy, text, color) {
  w <- 98
  h <- 24
  c(
    sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="12" fill="%s" fill-opacity="0.72" stroke="%s" stroke-width="1.4" stroke-opacity="0.65"/>',
            cx - w / 2, cy - h / 2, w, h, bg_bot, color),
    sprintf('<text x="%.1f" y="%.1f" text-anchor="middle" font-family="%s" font-size="13.5" font-weight="700" fill="%s">%s</text>',
            cx, cy + 4.8, mono, color, text)
  )
}

edge_line <- function(x0, y0, x1, y1, color, width = 3, dash = "2 7") {
  sprintf('<path d="M%.1f %.1f L%.1f %.1f" stroke="%s" stroke-width="%.1f" stroke-linecap="round" stroke-dasharray="%s" fill="none" stroke-opacity="0.9"/>',
          x0, y0, x1, y1, color, width, dash)
}

# Two symmetric 3-target chains converging on the central key.
left_chain <- list(x = c(118, 154, 190), y = c(162, 192, 222))
right_chain <- list(x = c(402, 366, 330), y = c(162, 192, 222))
key <- c(x = 260, y = 262)

edges <- c(
  edge_line(left_chain$x[1L] + 12, left_chain$y[1L] + 10,
            left_chain$x[2L] - 12, left_chain$y[2L] - 10, teal, 2.8),
  edge_line(left_chain$x[2L] + 12, left_chain$y[2L] + 10,
            left_chain$x[3L] - 12, left_chain$y[3L] - 10, teal, 2.8),
  edge_line(right_chain$x[1L] - 12, right_chain$y[1L] + 10,
            right_chain$x[2L] + 12, right_chain$y[2L] - 10, amber, 2.8),
  edge_line(right_chain$x[2L] - 12, right_chain$y[2L] + 10,
            right_chain$x[3L] + 12, right_chain$y[3L] - 10, amber, 2.8),
  edge_line(left_chain$x[3L] + 14, left_chain$y[3L] + 8,
            key[["x"]] - 44, key[["y"]] - 18, teal, 3.2),
  edge_line(right_chain$x[3L] - 14, right_chain$y[3L] + 8,
            key[["x"]] + 44, key[["y"]] - 18, amber, 3.2),
  edge_line(key[["x"]], key[["y"]] + 46, key[["x"]], 342, accent, 3.4, "3 7")
)

nodes <- c(
  unlist(Map(target_node, left_chain$x, left_chain$y, 15, teal)),
  unlist(Map(target_node, right_chain$x, right_chain$y, 15, amber))
)

labels <- c(
  pill_label(184, 126, "_targets", teal),
  pill_label(336, 126, "_targets", amber)
)

duck <- function(cx, cy, r) {
  c(
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="url(#key-glow)"/>', cx, cy, r * 1.65),
    sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f" fill="%s"/>',
            cx + r * 0.56, cy - r * 0.27, r * 0.92, r * 0.54, r * 0.27, bill_fill),
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="%s" stroke="%s" stroke-width="5.5"/>',
            cx, cy, r, duck_fill, ink_dark),
    sprintf('<text x="%.1f" y="%.1f" text-anchor="middle" font-family="%s" font-size="24" font-weight="700" fill="%s">key</text>',
            cx - 1.5, cy + 8.5, mono, ink_dark)
  )
}

# Durable strata: trapezoidal rows of rounded capsules, with one shared object
# highlighted in the upper band where the drop-line lands.
strata <- character()
row_y <- seq(338, 418, by = 10)
for (k in seq_along(row_y)) {
  half <- 64 + k * 14
  fill <- if (k <= 4L) strata_hi else strata_lo
  opacity <- 0.96 - (k - 1L) * 0.04
  x <- 260 - half + stats::runif(1, 0, 8)
  while (x < 260 + half - 14) {
    x1 <- min(x + stats::runif(1, 22, 54), 260 + half)
    # Leave a clean gap for the highlighted shared object on row 2.
    overlaps_accent <- (k == 2L) && !(x1 < 232 || x > 288)
    if (!overlaps_accent && (x1 - x) >= 12) {
      strata <- c(strata, capsule(x, x1, row_y[[k]], 5.0 - k * 0.12, fill, opacity))
    }
    x <- x1 + stats::runif(1, 7, 13)
  }
}

shared_object <- c(
  sprintf('<rect x="234" y="340" width="52" height="16" rx="8" fill="%s" fill-opacity="0.30"/>', accent),
  sprintf('<rect x="238" y="343" width="44" height="10" rx="5" fill="%s"/>', accent)
)

hex_outer <- "260,8 512,154 512,446 260,592 8,446 8,154"
hex_inner <- "260,24 498,162 498,438 260,576 22,438 22,162"

svg <- c(
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 600" width="520" height="600" role="img" aria-labelledby="title">',
  '  <title id="title">tarshare</title>',
  '  <defs>',
  '    <radialGradient id="bg" cx="50%" cy="42%" r="65%">',
  sprintf('      <stop offset="0%%" stop-color="%s"/>', bg_top),
  sprintf('      <stop offset="100%%" stop-color="%s"/>', bg_bot),
  '    </radialGradient>',
  '    <radialGradient id="key-glow" cx="50%" cy="50%" r="50%">',
  sprintf('      <stop offset="0%%" stop-color="%s" stop-opacity="0.30"/>', duck_fill),
  sprintf('      <stop offset="100%%" stop-color="%s" stop-opacity="0"/>', duck_fill),
  '    </radialGradient>',
  '  </defs>',
  sprintf('  <polygon points="%s" fill="url(#bg)"/>', hex_outer),
  sprintf('  <polygon points="%s" fill="none" stroke="%s" stroke-width="2" stroke-linejoin="round" stroke-opacity="0.7"/>',
          hex_inner, inner_line),
  paste0("  ", edges),
  paste0("  ", nodes),
  paste0("  ", labels),
  paste0("  ", strata),
  paste0("  ", shared_object),
  paste0("  ", duck(key[["x"]], key[["y"]], 43)),
  sprintf(
    '  <text x="260" y="486" text-anchor="middle" font-family="%s" font-size="54" font-weight="700" letter-spacing="-0.5"><tspan fill="#ffffff">tar</tspan><tspan fill="%s">share</tspan></text>',
    sans, border
  ),
  sprintf('  <polygon points="%s" fill="none" stroke="%s" stroke-width="14" stroke-linejoin="round"/>',
          hex_outer, border),
  '</svg>'
)

writeLines(svg, "man/figures/logo.svg")
rsvg::rsvg_png("man/figures/logo.svg", "man/figures/logo.png", width = 520)
