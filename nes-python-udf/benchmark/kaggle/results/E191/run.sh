#!/bin/bash
# E191: where do the page faults of the Codon compiles come from? One systest process per run with the E177 order.
# Variants: base; membind (numactl --membind=1: NUMA balancing skips bound memory, no NUMA hint faults);
# notrim (glibc keeps freed memory: trim/mmap thresholds raised); both; thp and membind_thp (malloc asks for transparent huge pages).
# Per run: minor faults and max RSS of the process (GNU time), system-wide numa_hint_faults delta, compile stats.
set -u
B=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/cmake-build-relwithdebinfo-libstdcxx-none
K=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/kaggle
D=$K/results/E191
NOTRIM="glibc.malloc.trim_threshold=17179869184:glibc.malloc.mmap_threshold=33554432"
ROUNDS=${ROUNDS:-3}
VARIANTS=${VARIANTS:-base membind notrim both}
FIRST=${FIRST:-1}
for round in $(seq $FIRST $ROUNDS); do
  for v in $VARIANTS; do
    S=$(mktemp -d /tmp/e191-XXXX)
    pre=(); envs=()
    case $v in membind|both|membind_thp) pre=(numactl --membind=1);; esac
    case $v in notrim|both) envs=(GLIBC_TUNABLES=$NOTRIM);; thp|membind_thp) envs=(GLIBC_TUNABLES=glibc.malloc.hugetlb=1);; esac
    h0=$(awk '/^numa_hint_faults /{print $2}' /proc/vmstat)
    ( cd $B && env XDG_CACHE_HOME=$S/cache "${envs[@]}" /usr/bin/time -f "%R %M %e %S" -o $S/time.txt \
        "${pre[@]}" taskset -c 16-19 $B/nes-systests/systest/systest -t $K/results/E190/chart_order.test --workingDir $S/work \
        --udf-import-path $K/cases/compile --udf-import-path $K/udfs -- --worker.python_udf.compile_cache=false \
        --worker.python_udf.compile_stats_path=$S/stats.jsonl > $S/out.txt 2>&1 )
    h1=$(awk '/^numa_hint_faults /{print $2}' /proc/vmstat)
    read minflt maxrss wall sys < $S/time.txt
    python3 - "$v" "$round" "$minflt" "$maxrss" "$wall" "$sys" "$((h1-h0))" "$S/stats.jsonl" >> $D/runs.jsonl <<'PY'
import json, sys
v, rnd, minflt, maxrss, wall, systime, hint, stats = sys.argv[1:]
recs = [json.loads(l) for l in open(stats)]
print(json.dumps(dict(variant=v, round=int(rnd), minflt=int(minflt), maxrss_kb=int(maxrss), wall_s=float(wall), sys_s=float(systime),
    numa_hint_faults=int(hint), compiles=[dict(pos=r["process_index"], total_ms=r["total_ms"], phases_ms=r["phases_ms"]) for r in recs])))
PY
    echo "$v r$round minflt=$minflt maxrss=${maxrss}kB sys=${sys}s hint=$((h1-h0)) totals=$(python3 -c "import json;print([round(json.loads(l)['total_ms']) for l in open('$S/stats.jsonl')])")"
    rm -rf $S
  done
done
