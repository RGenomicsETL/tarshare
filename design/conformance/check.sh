#!/bin/sh
# Build the candidate R package and check concrete traces and SQL mutants.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
out=${1:-$(mktemp -d "${TMPDIR:-/tmp}/tarshare-conformance.XXXXXX")}
mkdir -p "$out"
out=$(CDPATH= cd -- "$out" && pwd)
jar=${TLA2TOOLS:-$out/tla2tools.jar}
if [ ! -f "$jar" ]; then
  curl --fail --location --retry 2 \
    https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar \
    --output "$jar"
fi
printf '%s  %s\n' \
  936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88 \
  "$jar" | sha256sum --check
export TLA2TOOLS="$jar"
mkdir -p "$out/lib"
export R_LIBS="$out/lib${R_LIBS:+:$R_LIBS}"
if ! R CMD INSTALL --library="$out/lib" "$root" > "$out/install.log" 2>&1; then
  tail -n 40 "$out/install.log"
  exit 1
fi
failed=0
run_trace() {
  scenarios=$1
  mutant=$2
  if Rscript "$root/design/conformance/check.R" "$root" "$out" "$scenarios" "$mutant" \
       > "$out/$mutant.log" 2>&1; then
    printf '%s: expectation met\n' "$mutant"
  else
    printf '%s: expectation failed\n' "$mutant"
    failed=1
  fi
  tail -n 40 "$out/$mutant.log"
}
run_trace read-hold,upload-hold,stale-publish,epoch-reuse none
run_trace read-hold ignore-read-holds
run_trace upload-hold ignore-upload-holds
run_trace stale-publish unfenced-publish
run_trace epoch-reuse row-local-epochs
if ! Rscript "$root/design/conformance/check-oracle.R" "$root" "$out"; then
  failed=1
fi
stale="$out/stale-oracle"
mkdir -p "$stale"
cp "$out/manifest-broken-publish.json" "$out/manifest-wrong-claim-state.json" \
   "$out/manifest-wrong-lease-epoch.json" "$stale/"
if TLA2TOOLS= Rscript "$root/design/conformance/check-oracle.R" "$root" "$stale" > "$stale/check.log" 2>&1; then
  printf 'Stale oracle evidence was accepted\n'
  failed=1
elif grep -Fq 'Oracle control did not produce fresh evidence' "$stale/check.log" && \
     [ ! -f "$stale/manifest-broken-publish.json" ]; then
  printf 'Stale oracle evidence rejected\n'
else
  printf 'Fresh-evidence control failed; see %s/check.log\n' "$stale"
  failed=1
fi
printf 'Conformance evidence: %s\n' "$out"
exit "$failed"
