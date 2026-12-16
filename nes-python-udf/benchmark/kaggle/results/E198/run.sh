#!/bin/bash
# E198 A/B: 7-UDF order (E190 chart_order) with the Codon fork fix, three variants taking turns: off (NES_CODON_EMIT_ALL=1,
# base emitted again), visible (NES_CODON_SHOW_LLVM_FUNCS=1, filter of E197: base inline-LLVM functions visible), on (all hidden).
# One systest process per run, compile cache off, memory bound to node 1, CPUs 16-19. Same binary for both.
set -u
W=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup
B=$W/cmake-build-relwithdebinfo-libstdcxx-none
K=$W/nes-python-udf/benchmark/kaggle
D=$K/results/E198
ROUNDS=${ROUNDS:-10}
for round in $(seq 1 $ROUNDS); do
  for v in off visible on; do
    S=$(mktemp -d /tmp/e196-XXXX)
    envs=(); [ $v = off ] && envs=(NES_CODON_EMIT_ALL=1); [ $v = visible ] && envs=(NES_CODON_SHOW_LLVM_FUNCS=1)
    ( cd $B && env XDG_CACHE_HOME=$S/cache "${envs[@]}" numactl --membind=1 taskset -c 16-19 $B/nes-systests/systest/systest \
        -t $K/results/E190/chart_order.test --workingDir $S/work --udf-import-path $K/cases/compile --udf-import-path $K/udfs -- \
        --worker.python_udf.compile_cache=false --worker.python_udf.compile_stats_path=$S/stats.jsonl > $S/out.txt 2>&1 )
    status=$?
    python3 - "$v" "$round" "$status" "$(cut -d' ' -f1-3 /proc/loadavg)" "$S/stats.jsonl" >> $D/runs.jsonl <<'PY'
import json, sys
v, rnd, status, load, stats = sys.argv[1:]
recs = [json.loads(l) for l in open(stats)]
print(json.dumps(dict(variant=v, round=int(rnd), exit=int(status), loadavg=load,
    compiles=[dict(pos=r["process_index"], total_ms=r["total_ms"], phases_ms=r["phases_ms"], module_sizes=r.get("module_sizes")) for r in recs])))
PY
    echo "$v r$round exit=$status load=$(cut -d' ' -f1 /proc/loadavg) $(python3 -c "import json;print([round(json.loads(l)['total_ms']) for l in open('$S/stats.jsonl')])")"
    rm -rf $S
  done
done
