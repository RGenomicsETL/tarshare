# Generate man/figures/logo.svg and logo.png, the tarshare hex sticker.
# Run from the package root: Rscript man/figures/logo.R
#
# Read downward, in the halftone strokes of the DuckHTS sticker. Two targets
# pipelines, each a chain of archery targets with its own store label, name the
# same computation differently. Both chains reach one duck, the computation
# key. Under it the result rests in a stack of strata that outlive the
# pipelines, one object drawn in red: computed once, kept, read by both.

set.seed(11)

ink <- "#b3a300"
dark <- "#1b1f2a"
accent <- "#e8492a"
bill <- "#ff8a1f"
mono <- "'DejaVu Sans Mono', 'Menlo', 'Consolas', monospace"

bead <- function(x, y, r) sprintf('<circle cx="%.1f" cy="%.1f" r="%.2f"/>', x, y, r)
capsule <- function(x0, x1, y, h) {
  sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.2f" rx="%.2f"/>',
          x0 - h / 2, y - h / 2, x1 - x0 + h, h, h / 2)
}

# A target: an archery target, two rings around a solid centre.
target <- function(cx, cy, r) {
  ring <- function(radius, width) {
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="none" stroke="%s" stroke-width="%.1f"/>',
            cx, cy, radius, ink, width)
  }
  centre <- sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="%s"/>', cx, cy, r * 0.28, ink)
  c(ring(r, 2.6), ring(r * 0.62, 2.6), centre)
}

store_label <- function(x, y, label) {
  sprintf('<text x="%.1f" y="%.1f" text-anchor="middle" font-family="%s" font-size="17" font-weight="700" fill="%s">%s</text>',
          x, y, mono, dark, label)
}

# An edge between targets: a dashed stroke.
edge <- function(x0, y0, x1, y1, width = 2.5) {
  sprintf('<path d="M%.1f %.1f L%.1f %.1f" stroke="%s" stroke-width="%.1f" stroke-linecap="round" stroke-dasharray="1 6" fill="none"/>',
          x0, y0, x1, y1, ink, width)
}

pipeline_a <- list(x = c(140, 166, 192), y = c(130, 166, 202))
pipeline_b <- list(x = c(380, 354, 328), y = c(130, 166, 202))
key <- c(x = 260, y = 268)

nodes <- c(
  unlist(Map(target, pipeline_a$x, pipeline_a$y, 14)),
  unlist(Map(target, pipeline_b$x, pipeline_b$y, 14))
)
labels <- c(store_label(160, 104, "_targets"), store_label(360, 104, "_targets"))
edges <- c(
  edge(pipeline_a$x[-3L], pipeline_a$y[-3L] + 13, pipeline_a$x[-1L], pipeline_a$y[-1L] - 13),
  edge(pipeline_b$x[-3L], pipeline_b$y[-3L] + 13, pipeline_b$x[-1L], pipeline_b$y[-1L] - 13),
  edge(pipeline_a$x[[3L]] + 10, pipeline_a$y[[3L]] + 10, key[["x"]] - 38, key[["y"]] - 22, 3),
  edge(pipeline_b$x[[3L]] - 10, pipeline_b$y[[3L]] + 10, key[["x"]] + 30, key[["y"]] - 30, 3),
  edge(key[["x"]], key[["y"]] + 44, key[["x"]], 336, 3)
)

# The key: the round-headed duck of the Rducks and DuckHTS stickers.
duck <- function(cx, cy, r, label, size) {
  c(sprintf('<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" rx="%.1f" fill="%s"/>',
            cx + r * 0.6, cy - r * 0.28, r * 0.9, r * 0.56, r * 0.28, bill),
    sprintf('<circle cx="%.1f" cy="%.1f" r="%.1f" fill="#ffffff" stroke="%s" stroke-width="%.1f"/>',
            cx, cy, r, dark, max(4, r * 0.13)),
    sprintf('<text x="%.1f" y="%.1f" text-anchor="middle" font-family="%s" font-size="%d" font-weight="700" fill="%s">%s</text>',
            cx - r * 0.04, cy + size * 0.36, mono, size, dark, label))
}

# Strata: rows of capsules, wider towards the bottom, so the store reads as
# sediment that accumulates and stays.
strata <- character()
row_y <- seq(344, 432, by = 8)
for (k in seq_along(row_y)) {
  half <- 70 + k * 12
  x <- 260 - half + stats::runif(1, 0, 10)
  while (x < 260 + half - 12) {
    x1 <- min(x + stats::runif(1, 18, 56), 260 + half)
    strata <- c(strata, capsule(x, x1, row_y[[k]], 3.6 - k * 0.12))
    x <- x1 + stats::runif(1, 6, 14)
  }
}
object <- sprintf('<rect x="244" y="356" width="32" height="10" rx="5" fill="%s"/>', accent)

hexagon <- "260,6 514,153 514,447 260,594 6,447 6,153"
svg <- c(
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 520 600" width="520" height="600" role="img" aria-labelledby="title">',
  '  <title id="title">tarshare</title>',
  '  <defs>',
  '    <linearGradient id="bg" x1="0" y1="0" x2="0" y2="1">',
  '      <stop offset="0" stop-color="#fff100"/>',
  '      <stop offset="1" stop-color="#fff7a8"/>',
  '    </linearGradient>',
  '  </defs>',
  sprintf('  <polygon points="%s" fill="url(#bg)"/>', hexagon),
  paste0("  ", edges),
  paste0("  ", nodes),
  sprintf('  <g fill="%s">', ink),
  paste0("    ", strata),
  '  </g>',
  paste0("  ", labels),
  paste0("  ", c(object, duck(key[["x"]], key[["y"]], 42, "key", 22))),
  sprintf('  <text x="260" y="512" text-anchor="middle" fill="%s" font-family="%s" font-size="50" font-weight="700">tarshare</text>', dark, mono),
  sprintf('  <polygon points="%s" fill="none" stroke="%s" stroke-width="12" stroke-linejoin="round"/>', hexagon, dark),
  '</svg>'
)
writeLines(svg, "man/figures/logo.svg")
rsvg::rsvg_png("man/figures/logo.svg", "man/figures/logo.png", width = 520)
