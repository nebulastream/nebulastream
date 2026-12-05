## E171: the query before the rewrite of steps 3-5 against the rewritten query with each execution (2026-12-05)

**Question.** What does the rewrite of steps 3-5 cost? Before: one INLINE aggregate UDF (`assign_ensemble`). After: a small aggregate that packs the window (`collect_window`) and a scalar UDF (`assign_window`), which can run INLINE, in a free-threaded CPython or in separate processes.

**Setup.** NES 6f4f4f89a9 (the BatchesInFlight fix 02c4ed4424 included), relwithdebinfo, compiled mode, ensemble v2s+v2m on 3 GPUs, 120:30 windows, 32 worker threads, compile cache warm. Each run started on a quiet machine and was repeated when other processes used more than 4 CPUs on average (`results/E171/run_quiet.sh`). Two rounds per variant.
- Batch: the 24 videos (`stitched_24`, 11,102 frames) as fast as possible. `batch.py`: rate and CPUs from 10 % of the result on.
- Live: `stitched_24x2` at 59.94 frames/s, event trace on, only the second pass counts (as E166). `evaluate_live.sh`, `steady.py`.

**Batch (frames/s, CPUs, CPU ms per frame, both rounds).**

| Variant | Frames/s | CPUs | CPU ms per frame | Score |
|---|---|---|---|---|
| Old query, one INLINE aggregate | 81 / 77 | 8.6 / 7.7 | 106 / 100 | 0.9408 |
| Rewritten, INLINE | 75 / 76 | 7.4 / 7.7 | 99 / 102 | 0.9391 |
| Rewritten, free-threaded CPython | 77 / 76 | 15.9 / 16.0 | 208 / 210 | 0.9424 |
| Rewritten, separate processes (shared memory, HYBRID) | 83 / 92 | 20.0 / 20.9 | 241 / 227 | 0.9424 / 0.9407 |

**Live, latency per window in the second pass (mean over 2 rounds, range in brackets).**

| Variant | Mean | p99 | Tracking UDF | CPUs |
|---|---|---|---|---|
| Old query | 7.08 s (6.81-7.35) | 17.9 s | 6.86 s | 6.3 |
| Rewritten, INLINE | 7.12 s (7.02-7.23) | 20.8 s | 6.89 s | 6.3 |
| Rewritten, separate processes | 12.01 s (11.96-12.06) | 22.9 s | 11.63 s | 13.9 |
| Rewritten, free-threaded | 13.69 s (13.66-13.72) | 25.0 s | 13.39 s | 12.6 |

Add 0.99 s for the mean wait of a frame for the end of its window. Chart: `results/E171/steady.png`.

**Results.**
- The rewrite costs nothing in INLINE: same CPU per frame, same latency (7.08 against 7.12 s). The extra packing of the window is not measurable.
- In batch mode the GPUs limit all variants (75-92 frames/s). The other executions need about twice the CPU of INLINE.
- In the live runs, the tracking UDF in CPython takes 1.7x (separate processes) to 1.9x (free-threaded) the time of the Codon UDF.
- The rewrite is the condition for the slices of E168-E170: with slices (30:10:120:1, E170) the latency per frame is 3.5 s inline, 6.1 s out of process and 6.4 s free-threaded, against 8.1, 13.0 and 14.7 s here.
- The first run of the old query compiled two large aggregates with Codon (about 45 s each, one of them `assign_video`, which the query does not use). The rewritten query leaves out the UDFs that it does not use. With a warm compile cache, both start in about 40-45 s.
- Inline at 32 threads: 7.1 s per window. E166 measured 6.25 s at 16 threads (another commit). Not examined.
