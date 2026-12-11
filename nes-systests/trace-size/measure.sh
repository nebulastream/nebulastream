#!/bin/bash
# Measures the traced size of systest queries.
# Usage: measure.sh <build dir> <label> <test file:query> [extra systest args after the query, e.g. --optimizer join_strategy=HASH_JOIN]
#                   [-- extra worker args]
# Prints one tab-separated line: commit, label, query, extra args, PASSED/FAILED, blocks per traced pipeline, total blocks, total
# operations. The worker runs compiled, with Nautilus' trace dump on the console.
set -uo pipefail
build=$1; label=$2; query=$3; shift 3
systestArgs=(); workerArgs=()
while [ $# -gt 0 ] && [ "$1" != "--" ]; do systestArgs+=("$1"); shift; done
[ $# -gt 0 ] && shift && workerArgs=("$@")
repo=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
commit=$(git -C "$repo" rev-parse --short HEAD)
[ -n "$(git -C "$repo" status --porcelain --untracked-files=no)" ] && { echo "refusing: uncommitted changes in $repo" >&2; exit 2; }
work=$(mktemp -d /tmp/trace-size.XXXXXX)
log="$work/systest.log"
( cd "$repo" && timeout 1200 "$build/nes-systests/systest/systest" -t "$query" --workingDir="$work/wd" "${systestArgs[@]}" -- \
    --worker.default_query_execution.execution_mode=COMPILER --worker.dump_compilation_result=CONSOLE "${workerArgs[@]}" ) > "$log" 2>&1
status=$(grep -oE "PASSED|FAILED" "$log" | head -1); status=${status:-ERROR}
# Count only the after_tracing section of each pipeline; the dump's later sections (after_ssa, ...) repeat the blocks
sizes=$(awk '/^[a-z_]+ -- [0-9]/{inTrace=($1=="after_tracing"); if(inTrace){n++; b[n]=0; o[n]=0}} inTrace && /^B[0-9]+\(/{b[n]++} inTrace && /^\t/{o[n]++}
    END{tb=0; to=0; s=""; for(i=1;i<=n;i++){ s=s (i>1?",":"") b[i]; tb+=b[i]; to+=o[i] } printf "%s\t%d\t%d", s, tb, to}' "$log")
printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$commit" "$label" "$query" "${systestArgs[*]} ${workerArgs[*]}" "$status" "$sizes"
[ "$status" = "PASSED" ] && rm -rf "$work" || echo "log kept: $log" >&2
