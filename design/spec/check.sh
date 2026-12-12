#!/bin/sh
# Model-check Tarshare under both configurations, then verify that each
# seeded protocol bug is caught by TLC.
# Usage: TLA2TOOLS=/path/to/tla2tools.jar sh design/spec/check.sh
set -eu
jar=${TLA2TOOLS:?set TLA2TOOLS to tla2tools.jar}
here=$(cd "$(dirname "$0")" && pwd)
work=${TARSHARE_SPEC_EVIDENCE:-$(mktemp -d)}
mkdir -p "$work"
work=$(cd "$work" && pwd)
sha256sum "$jar" "$here/Tarshare.tla" "$here/Tarshare.cfg" "$here/TarshareAwait.cfg" > "$work/inputs.sha256"
printf 'Model-check evidence: %s\n' "$work"

tlc() {
  log="$work/$(basename "$1")-$2.log"
  meta=$(mktemp -d "$work/meta.XXXXXX")
  status=0
  (cd "$1" && java -XX:ActiveProcessorCount=2 -XX:+UseParallelGC -Xmx2g -cp "$jar" tlc2.TLC \
    -workers 2 -seed 1 -fp 0 -deadlock -metadir "$meta" -config "$2" \
    Tarshare.tla) > "$log" 2>&1 || status=$?
  rm -rf "$meta"
  case "$status" in
    0) grep -q 'No error has been found' "$log" || return 1 ;;
    12) grep -q 'Error: Invariant .* is violated' "$log" || return 1 ;;
    13) grep -q 'Error: Temporal properties were violated' "$log" || return 1 ;;
    *) printf 'TLC failed with exit status %s; see %s\n' "$status" "$log"; return 1 ;;
  esac
  grep -E 'No error has been found|is violated|was violated|were violated|^[0-9]+ states generated' "$log" |
    sed -n '1,2p'
}

mutant() {
  dir="$work/$1"
  mkdir -p "$dir"
  cp "$here/Tarshare.tla" "$here/Tarshare.cfg" "$dir/"
  perl -0pi -e "$2" "$dir/Tarshare.cfg"
  perl -0pi -e "$3" "$dir/Tarshare.tla"
  if cmp -s "$here/Tarshare.tla" "$dir/Tarshare.tla"; then
    echo "[$1] mutation did not apply"; exit 1
  fi
  diff -u "$here/Tarshare.tla" "$dir/Tarshare.tla" > "$dir/mutation.patch" || [ "$?" -eq 1 ]
  out=$(tlc "$dir" Tarshare.cfg)
  echo "[$1] $out"
  echo "$out" | grep -q "violated" || { echo "[$1] EXPECTED VIOLATION NOT FOUND"; exit 1; }
}

echo "[workers]"
out_w=$(tlc "$here" Tarshare.cfg)
echo "$out_w"
echo "$out_w" | grep -q "No error has been found" || exit 1

echo "[awaiter]"
out_a=$(tlc "$here" TarshareAwait.cfg)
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
  's{(^StepCommit\(c\) ==\n.*?)(?=^Suspend\(c\) ==)}{
    my $op = $1;
    $op =~ s/ELSE IF step_state\[k\]\[s\] = "completed"/ELSE IF FALSE/ or die "Missing StepCommit completed guard";
    $op =~ s/IF run_state\[k\] # "running" \\\/ lease\[k\] # c \\\/ held_epoch\[c\] # epoch\[k\]/IF run_state[k] # "running"/ or die "Missing StepCommit epoch guard";
    $op
  }mse or die "StepCommit operator not found";'

# 7. Completed step not replayed: EffectOnce violated.
mutant step-not-replayed '' \
  's/ELSE IF step_state\[k\]\[s\] = "completed"/ELSE IF FALSE/'

# 8. Cancel overwrites a published result: breaks OneResult / OpenOrPublished.
mutant cancel-published '' \
  's/run_state\[k\] \\in \{"runnable", "running", "suspended"\}/run_state[k] \\in {"runnable", "running", "suspended", "published"}/'
