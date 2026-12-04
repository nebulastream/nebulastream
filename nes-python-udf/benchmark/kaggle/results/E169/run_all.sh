#!/bin/bash
# E169: the score of shorter windows (C:W, as E167) and of slices (S:W:N:H, as E168) on all 120 videos, as fast as the query runs. INLINE, 32 worker threads.
# Usage: run_all.sh WINDOWS [WINDOWS ...]
cd "$(dirname "$(realpath "$0")")/../.."
for windows in "$@"; do
    n=E169_${windows//:/_}; echo "== $n $(date +%T) commit $(git rev-parse --short HEAD)"
    if [ "${windows//[^:]/}" = ::: ]; then export M4_SLICES=$windows; unset M4_STEPS_WINDOW; else export M4_STEPS_WINDOW=$windows; unset M4_SLICES; fi
    THREADS=32 timeout 2400 ./run_udf_mode.sh $n INLINE stitched_all1 2>&1 | tail -1
done
