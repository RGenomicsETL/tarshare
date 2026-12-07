#!/bin/sh
# Model-check TarshareV2 under both configurations, then verify that each
# seeded protocol bug is caught by TLC.
# Usage: TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh
set -eu
jar=${TLA2TOOLS:?set TLA2TOOLS to tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

tlc() {
  (cd "$1" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto \
    -deadlock -metadir "$(mktemp -d "$work/meta.XXXXXX")" -config "$2" \
    TarshareV2.tla 2>&1) |
    grep -E "No error has been found|is violated|was violated|^[0-9]+ states generated" |
    sed -n "1,2p"
}

mutant() {
  dir="$work/$1"
  mkdir -p "$dir"
  cp "$here/TarshareV2.tla" "$here/TarshareV2.cfg" "$dir/"
  perl -0pi -e "$2" "$dir/TarshareV2.cfg"
  perl -0pi -e "$3" "$dir/TarshareV2.tla"
  if cmp -s "$here/TarshareV2.tla" "$dir/TarshareV2.tla"; then
    echo "[$1] mutation did not apply"; exit 1
  fi
  out=$(tlc "$dir" TarshareV2.cfg)
  echo "[$1] $out"
  echo "$out" | grep -q "violated" || { echo "[$1] EXPECTED VIOLATION NOT FOUND"; exit 1; }
}

echo "[workers]"
out_w=$(tlc "$here" TarshareV2.cfg)
echo "$out_w"
echo "$out_w" | grep -q "No error has been found" || exit 1

echo "[awaiter]"
out_a=$(tlc "$here" TarshareV2Await.cfg)
echo "$out_a"
echo "$out_a" | grep -q "No error has been found" || exit 1

# 1. Hit without connection-scoped read_hold: concurrent Release + two-phase GC breaks FetchSafe.
mutant hit-without-read-hold '' \
  's/\/\\ read_holds'"'"' = read_holds \\cup \{<<c, actions\[k\]>>\}/\/\\ UNCHANGED read_holds/'

# 2. Publish without put-if-absent or epoch fencing overwrites a published result: breaks OneResult.
mutant publish-overwrites '' \
  's/ELSE IF run_state\[k\] = "published"/ELSE IF FALSE/; s/ELSE IF lease\[k\] # c \\\/ held_epoch\[c\] # epoch\[k\]/ELSE IF FALSE/'

# 3. GCSweep ignores upload_holds and Publish skips committed check: breaks ActionsHaveObjects.
mutant gc-ignores-upload-holds '' \
  's/\\cup \(\{upload_holds\[c\] : c \\in Clients\} \\ \{None\}\)//; s/ELSE IF result\[c\] \\notin committed/ELSE IF FALSE/'

# 4. GCSweep ignores step_val: breaks StepArtifactsHaveObjects.
mutant gc-drops-step-artifacts '' \
  's/\\cup \(\{step_val\[k\]\[s\] : k \\in Keys, s \\in Steps\} \\ \{None\}\)//'

# 5. GCSweep ignores read_holds: breaks FetchSafe when shared owner releases.
mutant gc-ignores-read-holds '' \
  's/\\cup \{h\[2\] : h \\in read_holds\}//'

# 6. StepCommit overwrites completed step without epoch fencing: breaks StepAgreement.
mutant step-commit-overwrites '' \
  's/ELSE IF step_state\[k\]\[s\] = "completed"/ELSE IF FALSE/; s/IF run_state\[k\] # "running" \\\/ lease\[k\] # c \\\/ held_epoch\[c\] # epoch\[k\]/IF run_state[k] # "running"/'

# 7. Completed step not replayed: EffectOnce violated.
mutant step-not-replayed '' \
  's/ELSE IF step_state\[k\]\[s\] = "completed"/ELSE IF FALSE/'

# 8. Cancel overwrites a published result: breaks OneResult / OpenOrPublished.
mutant cancel-published '' \
  's/run_state\[k\] \\in \{"runnable", "running", "suspended"\}/run_state[k] \\in {"runnable", "running", "suspended", "published"}/'
