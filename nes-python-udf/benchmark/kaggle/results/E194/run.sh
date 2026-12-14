#!/bin/bash
# Renumbered from E192 (2026-12-14, the id was taken twice). It ran in the shared checkout python-udfs-perf-eval-c8fd23; the records
# (benchmark/results/E194*-*.jsonl) and harness logs still carry the former id in their "experiment" field.
# E194: steady-state cost per row of the UDFBench Codon UDFs (udfbench_codon_bench.py, one worker thread, single node),
# default against memory bound to NUMA node 1 of CPUs 16-19 (numactl --membind=1, no NUMA hint faults) and malloc with transparent huge pages (GLIBC_TUNABLES=glibc.malloc.hugetlb=1, inherited by systest).
# Passes alternate; stem is left out (105 s per query). Minor faults and system time of each pass from GNU time
# (the harness waits for systest, so the counts include it).
set -u
H=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/harness
D=/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/codon-memory-setup/nes-python-udf/benchmark/kaggle/results/E194
UDFS=clean,cleandate,converttoeuro,extractclass,extractcode,extractday,extractfunder,extractid,extractmonth,extractprojectid,extractyear,filterstopwords,frequentterms,jaccard,jpack,jsoncount,jsonparse,jsort,jsortvalues,keywords,log_10,lowerize,removeshortterms,addnoise
PASSES=${PASSES:-3}
for pass in $(seq ${FIRST:-1} $PASSES); do
  for v in ${VARIANTS:-default membind thp}; do
    envs=(); pre=(); [ $v = thp ] && envs=(GLIBC_TUNABLES=glibc.malloc.hugetlb=1); [ $v = membind ] && pre=(numactl --membind=1)
    start=$(date +%s)
    env "${envs[@]}" /usr/bin/time -f "%R %S %e" -o $D/time${TAG:-}_${v}_$pass.txt "${pre[@]}" python3 $D/bench.py --experiment E194${TAG:-}-$v-p$pass \
      --rounds ${ROUNDS:-1} --cpus 16-19 --scratch /tmp/e192 --udfs ${SUBSET:-$UDFS} > $D/harness${TAG:-}_${v}_$pass.txt 2>&1
    echo "$v pass $pass: exit $? $(($(date +%s)-start)) s, minflt/sys/wall $(cat $D/time${TAG:-}_${v}_$pass.txt); $(uptime)"
  done
done
# Second part (E194b): TAG=b ROUNDS=3 PASSES=3 SUBSET=addnoise,clean,cleandate,filterstopwords,jaccard,jpack,jsoncount,jsonparse,jsort,jsortvalues,keywords
