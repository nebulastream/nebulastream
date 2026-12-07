#!/bin/bash
# E176 (copy of E173/cache_systest.sh): wall time of the UDF systests (nes-systests/udf without the large group) with an empty and a full Codon compile cache, in both
# execution modes. Each round: empty cache -> INTERPRETER (fills it) -> INTERPRETER -> COMPILER; empty cache -> COMPILER (fills it) -> COMPILER.
# CPUs 64-127. Usage: cache_systest.sh ROUNDS
set -u
here=$(cd "$(dirname "$0")" && pwd); repo=$(git -C "$here" rev-parse --show-toplevel); B=$repo/cmake-build-relwithdebinfo-libstdcxx-none
commit=$(git -C "$here" rev-parse --short HEAD)
run() { # NAME MODE
    local s e; s=$(date +%s.%N)
    (cd $B && taskset -c 64-127 nes-systests/systest/systest -t $repo/nes-systests/udf -e large --workingDir /tmp/claude-2545/E173-systest -- \
        --worker.python_udf.venv=$B/nes-systests/systest/udf-process-venv --worker.default_query_execution.execution_mode=$2) > $here/sys_$1.log 2>&1
    local rc=$?; e=$(date +%s.%N)
    printf '{"name": "%s", "mode": "%s", "commit": "%s", "exit": %d, "wall_s": %.2f, "compiled": %d, "loaded": %d, "cache_mb": %.1f}\n' "$1" "$2" "$commit" $rc \
        "$(echo "$e - $s" | bc)" "$(grep -c "with Codon in" $here/sys_$1.log)" "$(grep -c "from the Codon compile cache" $here/sys_$1.log)" \
        "$(du -sm $XDG_CACHE_HOME | cut -f1)" | tee -a $here/systest.jsonl
}
for r in $(seq 1 $1); do
    export XDG_CACHE_HOME=$(mktemp -d /tmp/claude-2545/E173-syscache-XXXX)
    run r${r}_interpreter_empty INTERPRETER; run r${r}_interpreter_hit INTERPRETER; run r${r}_compiler_hit COMPILER
    rm -rf $XDG_CACHE_HOME; export XDG_CACHE_HOME=$(mktemp -d /tmp/claude-2545/E173-syscache-XXXX)
    run r${r}_compiler_empty COMPILER; run r${r}_compiler_hit2 COMPILER
    rm -rf $XDG_CACHE_HOME
done
