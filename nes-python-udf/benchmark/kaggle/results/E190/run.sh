#!/bin/bash
# E190: Codon compiles of chart_order with LLVM debug information on (default) and off (NES_CODON_DEBUG_INFO=0),
# alternating per round, with the probes of the WIP commit. Run from nes-python-udf/benchmark/kaggle.
set -e
BUILD=${BUILD:-/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/cmake-build-relwithdebinfo-libstdcxx-none}
OUT=results/E190
ROUNDS=${ROUNDS:-10}
python3 ../results/E184/wait_quiet.py  # CPUs 8-15 quiet for 60 s, once
for round in $(seq 1 "$ROUNDS"); do
  for mode in on off; do
    if [ "$mode" = off ]; then export NES_CODON_DEBUG_INFO=0; else unset NES_CODON_DEBUG_INFO; fi
    python3 ../harness/compile_order.py --build "$BUILD" --out "$OUT/order_$mode.jsonl" --runs 1 --cpus 8-11 \
      --import-path cases/compile --import-path udfs "$OUT/chart_order.test" 2>&1 | sed "s/^/[$mode r$round] /"
    uptime >> "$OUT/uptime.txt"
  done
done
