#!/usr/bin/env bash
# Milestone M5: Nsight Systems captures of a running ensemble. Start the run with
#   M4_WRAP="$NSYS launch --session-new=m5 --trace=cuda --cuda-graph-trace=graph" ./run_m5_ensemble.sh ...
# Then this script waits until all GPUs have a model, and at each of the given times (seconds after that) records SECONDS of the CUDA
# activity of the run (OUT/cuda_<time>.nsys-rep) and, at the same time, the hardware counters of all GPUs (OUT/gpu_<time>.nsys-rep;
# needs root).
# Usage: NSYS=.../bin/nsys nsys_capture.sh OUT SECONDS TIME [TIME ...]
set -u
out=$1; seconds=$2; shift 2
mkdir -p "$out"
until [ "$(nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits | sort -n | head -1)" -gt 2000 ]; do sleep 1; done
begin=$(date +%s)
for at in "$@"; do
    while [ $(($(date +%s) - begin)) -lt "$at" ]; do sleep 0.5; done
    echo "$(date +%T) capture at $at s"
    "$NSYS" start --session=m5 --output="$out/cuda_$at.nsys-rep" --force-overwrite=true
    sudo -n "$NSYS" profile --trace=none --sample=none --cpuctxsw=none --gpu-metrics-devices=all --gpu-metrics-frequency=10000 --output="$out/gpu_$at.nsys-rep" \
        --force-overwrite=true sleep "$seconds"
    "$NSYS" stop --session=m5
    sudo -n chown "$(id -u):$(id -g)" "$out/gpu_$at.nsys-rep"
done
