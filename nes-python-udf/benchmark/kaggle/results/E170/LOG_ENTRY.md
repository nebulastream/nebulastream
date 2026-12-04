# E170: the slices with the three executions of the UDFs

Index row: E170 | Slices of 30 + 10 frames, inline, in process and out of process | Inline 3.5 s per frame, separate processes 6.1 s, free-threaded 6.4 s; scores 0.944. Found and fixed a queue bug of the UDF processes.

**Setup.** Live video at 59.94 frames/s (two clients, 24 videos, two passes), steady state = second pass. M4_SLICES=30:10:120:1, 32 worker threads,
CPUs 64-127, COMPILER mode, one node. Two undisturbed runs per execution. Commit 44ffcdc5d9, and 02c4ed4424 for the out-of-process runs 3 and 4.
Out of process: SHARED_MEMORY_ZERO_COPY, HYBRID. In process: free-threaded CPython. The CPython versions use numpy.

**Command.** `results/E170/run_quiet.sh "inline_t32_r1 inline 32 30:10:120:1" "oop_t32_r3 oop 32 30:10:120:1" "ft_t32_r1 ft 32 30:10:120:1" ...`, then
`evaluate.sh NAME@SETTING ...` and `charts.py`. Output: `compare.txt`, `modes.png`, `settings.png`, log `run_quiet.log`.

| Execution | Windows of 120 + 30 (E166, 16 threads): s per frame, CPUs | Slices (32 threads): s per frame (runs) | p99 per frame | CPUs | Score |
|---|---|---|---|---|---|
| Inline (Codon) | 7.2, 5.7 | 3.5 (3.47, 3.46) | 6.6 s | 6.9 | 0.9439 |
| In process, free-threaded CPython | 14.5, 12.2 | 6.4 (6.47, 6.41) | 10.4 s | 15.0 | 0.9444 |
| Out of process, CPython | 13.0, 13.1 | 6.1 (6.10, 6.11) | 12.6 s | 16.1 | 0.9444 |

Latency per frame includes the wait for the end of the window. E166 gives the latency per window, so 0.99 s was added.

**Findings.**
- The slices halve the latency for each execution.
- Inline has the lowest latency and uses less than half of the CPUs.
- The CPython executions need more than 16 threads here: a slice takes about 4 s and comes every 0.5 s.

**Bug found (fixed in 02c4ed4424).** The first two out-of-process runs had 13.2 s and 12.7 s per frame, p99 36.6 s and 33.8 s. A UDF process got up to 8 batches
in advance after it answered one in under 10 ms. About 2 % of the slices are empty and return at once. After an empty slice, up to 7 slices of 3 s each
queued in one process while most of the others were idle (`handoffs.py`). The results wait for the oldest slice. Now a process that has worked on its batch for 10 ms gets
no more batches. The tracking windows of E166 (120 + 30) did not wait in any of the three rounds, so E166 stays valid. The throughput of cheap UDFs after the fix was not measured.

**Runs not used.** Other work on the machine disturbed some runs. `run_quiet.sh` waits for a quiet minute and repeats a run when other processes used more
than 4 CPUs on average or more than 20 CPUs for 30 s. The first runs with 16 threads (separate processes 12.7 s, free-threaded 15.8 s per frame) had all workers
busy and other load, so their latencies are not valid.

**Repeat for E168.** 15:10:120:2 (inline, 16 threads), undisturbed: 2.6 s per frame, p99 5.4 s, 8.5 CPUs, score 0.9352, unweighted 0.9312. The disturbed run had 3.4 s and 9.2 CPUs.
