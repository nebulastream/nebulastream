# E165: Where the latency of the ensemble query is (event trace), and what recording costs

Also in the shared log: https://claude.ai/artifact/FbNXQThUuqEZEQQNNkEDJK

Index row: E165 | 2026-12-04 | Latency trace of the ensemble query, per UDF execution | All three keep up with the live video, but a window takes
9.4 s INLINE and 16–17 s in CPython. Nearly all of the difference is the tracking UDF.

Commit: 6c0e74c17d (pull requests 2478, 2479, 2477 on this branch, plus the probes for UDF processes, models, IN_PROCESS UDFs and the video
source). The video server and the live input of gen_m4_test.py are in the commit that adds this file. Analyzer: /data-ssd/lukas/nes-latency-trace,
branch handoff-stages.

Commands: results/E165/run.sh (file at full speed), results/E165/run_live.sh (live), lateness.py and stages.py for the evaluation.
Configuration: 24 videos (stitched_24, 11,102 frames, 59.94 frames/s), three A100, CPUs 64-127, 64 GB, COMPILER, one node. CPython runs the NumPy
version of the UDFs. Out of process: SHARED_MEMORY_ZERO_COPY, HYBRID, one process per worker thread and operator. Traces:
/data-ssd/lukas/kaggle-nfl/traces (not in the repository).

## Cost of recording (file at full speed, 16 threads, one run each)

| Execution | Recording | Frames/s | CPU seconds per frame |
|---|---|---|---|
| INLINE | off / on | 82.7 / 83.1 | 0.088 / 0.089 |
| OUT_OF_PROCESS | off / on | 86.1 / 85.5 | 0.214 / 0.211 |
| IN_PROCESS, free-threaded | on | 66.9 | 0.190 |

No cost that one run can show. Frames/s as in E164 (rates.py); E164, the build without the trace, has 82.9 (INLINE, 32 threads) and 84.4 to 86.7
(OUT_OF_PROCESS, 16 threads).
A trace has 270 to 510 MB. 1316 to 1328 result buffers per run have a complete chain, none is incomplete.

## Latency with the live video (recording on, one run each)

Per window, from when its last frame was due in the video until its result. "Late" is the wait before the query reads the frame.

| Execution | Worker threads | Median s | p90 s | Mean s | Late | Tracking UDF | All else |
|---|---|---|---|---|---|---|---|
| INLINE | 8 | 7.8 | 16.3 | 9.4 | 3.2 | 5.9 | 0.3 |
| OUT_OF_PROCESS | 16 | 14.3 | 25.6 | 16.2 | 2.3 | 11.8 | 2.1 |
| IN_PROCESS, free-threaded | 16 | 16.4 | 25.0 | 17.0 | 3.2 | 13.3 | 0.4 |

- The tracking UDF (assign_window) works on one window in one call on one thread, so more threads do not make it faster.
- The frames fall behind by up to 15 s in two parts of the video (frames 0 to 3500 and 6300 to 7600), and the query catches up later. Cause: the one
  thread that launches all model calls stalls for up to 10 of 15 s, because TensorRT creates an execution context for each new input shape
  (launch_stalls.py, calls.py). The GPUs are not the limit there. Without these parts, the steps before the tracking take 0.14 s (INLINE), 0.18 s
  (IN_PROCESS) and 0.22 s (OUT_OF_PROCESS), see waterfall_normal.png. steps.txt mixes both situations.
- The wait of a frame for the end of its window (up to 2 s) is not included.
- The GPU reports how long it was busy with a call, not when; the trace places the call so that it ends when the poll finds it ready.
