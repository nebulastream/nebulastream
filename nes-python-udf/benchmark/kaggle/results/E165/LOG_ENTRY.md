# E165: Where the latency of the ensemble query is (event trace), and what recording costs

Status: not yet in the shared log (https://claude.ai/artifact/FbNXQThUuqEZEQQNNkEDJK), which was not reachable on 2026-12-04. Copy it there
as a row of the index and a section.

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
| INLINE | off / on | 77.0 / 78.6 | 0.092 / 0.092 |
| OUT_OF_PROCESS | off / on | 76.9 / 79.7 | 0.226 / 0.223 |
| IN_PROCESS, free-threaded | on | 61.4 | 0.200 |

No cost that one run can show. E164, the build without the trace, has 77.4 (INLINE, 32 threads) and 77–79 (OUT_OF_PROCESS, 16) with the same
formula (11,102 frames / time from the first to the last result). The numbers in the section of E164 use another interval and are higher.
A trace has 270 to 510 MB. 1316 to 1328 result buffers per run have a complete chain, none is incomplete.

## Latency with the live video (recording on, one run each)

Per window, from when its last frame was due in the video until its result. "Late" is the wait before the query reads the frame.

| Execution | Worker threads | Median s | p90 s | Mean s | Late | Tracking UDF | All else |
|---|---|---|---|---|---|---|---|
| INLINE | 8 | 7.8 | 16.3 | 9.4 | 3.2 | 5.9 | 0.3 |
| OUT_OF_PROCESS | 16 | 14.3 | 25.6 | 16.2 | 2.3 | 11.8 | 2.1 |
| IN_PROCESS, free-threaded | 16 | 16.4 | 25.0 | 17.0 | 3.2 | 13.3 | 0.4 |

- The tracking UDF (assign_window) works on one window in one call on one thread, so more threads do not make it faster.
- The frames fall behind by up to 15 s in two parts of the video (frames 0 to 3500 and 6300 to 7600), and the query catches up later. All three
  executions do so at the same places. Probably the models are the limit there, as the scenes with many helmets need more of them; not checked.
- The wait of a frame for the end of its window (up to 2 s) is not included.
- The GPU reports how long it was busy with a call, not when; the trace places the call so that it ends when the poll finds it ready.
