## E178: PyFlink baseline of the UDFBench scalar UDFs (2026-12-07)

**Index row.** E178 | 2026-12-07 | UDFBench scalar UDFs, cost per row: NES INLINE (Codon), IN_PROCESS, OUT_OF_PROCESS against PyFlink 2.3.0 thread and process mode; Flink thread ≈ NES IN_PROCESS (1.04x), Flink process 1.48x NES OUT_OF_PROCESS, 4.4x NES INLINE | 0c31784a0b | cost_per_row.png

**Question.** How do the Python UDFs of NES compare with PyFlink on the simple benchmark UDFs that NES supports?

**Setup.**
- Queries: the 25 queries of nes-systests/benchmark/UdfBenchCodonNumba.test (one UDF each, into a Void/blackhole sink), on the tiny and the x10 data in /dev/shm/streamudfbench-data. Cost per row = (time x10 - time tiny) / (rows x10 - rows tiny), best of 2 rounds, which leaves out fixed costs (job start, compile).
- Flink: PyFlink 2.3.0 (pinned; 2.3.1 was 3 days old), Python 3.12.15, OpenJDK 21, local mini cluster, streaming mode, parallelism 1, default bundle sizes, the unchanged UDFBench files (`flink/udfbench_flink.py`, `flink_udfs.py`). Thread mode: CPython embedded in the JVM (PEMJA); process mode: separate Python worker (Beam, gRPC). Each query a new table environment. --check: the Flink results of the 24 queries with a result column equal a direct call of the UDF row by row; addnoise (a filter) keeps 47,919 of 48,448 rows, as expected (529 rows with authors = 0 give None) (`check.jsonl`).
- NES: 0c31784a0b, relwithdebinfo, systest -b, one worker thread, compile cache off (`harness/udfbench_codon_bench.py`). INLINE: Codon (UdfBenchCodonNumba.test, Codon-adapted module). IN_PROCESS and OUT_OF_PROCESS: the unchanged UDFBench files, CPython 3.14 (UdfBenchInProcess.test, UdfBenchOutOfProcess.test, generated from the INLINE test; OUT_OF_PROCESS with worker.python_udf.venv = the systest udf-process-venv, default protocol ARROW_IPC, one process). All 50 queries passed in each round.
- Both on CPUs 8-15 (taskset), one after another on a quiet machine (`run_all.sh`, load below 6 at each start). The first OUT_OF_PROCESS run failed (pyarrow missing without the venv) and was repeated with the venv.
- converttoeuro and log_10 are left out: artifact_charges has 448 rows (x10: 4,480), so the difference of the two runs is a few ms, below the noise of a job start (values from -5 to 27 µs).

**Result** (µs per row, `summary.md`, `cost_per_row.png`): geometric means over 23 UDFs:

| | NES INLINE | NES IN_PROCESS | NES OUT_OF_PROCESS |
|---|---|---|---|
| Flink thread / NES | 2.27x (1.50-5.04) | 1.04x (0.85-1.43) | 0.76x (0.44-1.63) |
| Flink process / NES | 4.39x (2.84-6.78) | 2.01x (1.00-3.77) | 1.48x (0.90-2.22) |

- Cheap UDFs (extract*, 1.6-2.8 µs in Codon): Flink thread 3.5-4.4, NES IN_PROCESS 2.8-4.3, NES OUT_OF_PROCESS 5.9-9.6, Flink process 10.3-13.3 µs. The per-row overhead of the out-of-process paths dominates: about 3-5 µs in NES (Arrow over a socket), about 7-8 µs in Flink (Beam).
- Expensive UDFs (frequentterms, filterstopwords, keywords, stem): the Python code dominates; both CPython paths of each system are within about 15 %, Codon is 3-5x faster.
- stem: NES OUT_OF_PROCESS 1.94 ms, NES IN_PROCESS 3.05 ms, Flink 3.06-3.15 ms. Not explained (the UDF process runs the venv's CPython 3.14, the embedded one is NES's bridge build).

**Not covered.** CPU time (only wall time with one worker thread / parallelism 1), parallelism above 1, Flink's Pandas (vectorized) UDFs, bundle size tuning, NES OUT_OF_PROCESS with SHARED_MEMORY_ZERO_COPY, and the Python version difference (3.12 against 3.14; a control would run NES OUT_OF_PROCESS with a 3.12 venv).
