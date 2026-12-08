## E179: vectorized (pandas) Python UDFs in NES and PyFlink (2026-12-07)

**Index row.** E179 | 2026-12-07 | Four UDFBench UDFs per row and with pandas (NES CALLING_CONVENTION 'PANDAS', Flink Pandas UDFs): pandas is slower than per row for these cheap string UDFs in both systems; NES pandas 2.2-5.2x faster than Flink pandas; NES OUT_OF_PROCESS per row with 320 KB buffers is the fastest CPython variant (1.5-1.6 µs). PARTLY INVALID: the "Flink thread pandas" column is process mode (corrected 2026-12-08) | 97a45b0784 | pandas_cost_per_row.png

**INVALID: the column "Flink thread pandas" (found 2026-12-08).** PyFlink thread mode does not run Pandas UDFs. Flink falls back to process mode without a message. A probe UDF that returns `/proc/self/exe` gives `java` for a per-row UDF in thread mode, but `python3.12` (a Beam worker) for a Pandas UDF in thread mode. So this column is a second measurement of "Flink process pandas" (the values agree within 1-6 %), not a thread-mode result. Flink has no in-JVM pandas variant. The chart leaves the column out, and the comparisons below use Flink process pandas only. `udfbench_flink.py` now refuses `--mode thread --pandas`. The Flink thread per-row results are valid.

**Question.** Does a vectorized (pandas) UDF pay off, and how do NES's new PANDAS UDFs (0d7273d607) compare with Flink's Pandas UDFs?

**Setup.**
- UDFs: lowerize, extractyear, extractmonth, extractday (artifacts table: 48,448 rows tiny, 484,480 x10). Vectorized versions in `nes-systests/udf/pyudfs/StreamUDFBench/udfbench_pandas.py`; they give the results of the originals on all tiny rows with pandas 2.2.3 and 3.1.1 (`flink/check_pandas_udfs.py`). lowerize converts to Python objects first: with pandas 3, Arrow's str.lower differs from Python's in 2 titles (final sigma, Turkish dotted I).
- converttoeuro and log_10, which suit vectorization best, are not included: their table has 448 rows (see E178).
- NES 97a45b0784, relwithdebinfo, systest -b, one worker thread, compile cache off, venv udf-pandas (pandas 3.1.1, pyarrow 26.0.1, CPython 3.14), `harness/udfbench_codon_bench.py --udfs ... --option ...`. Tests UdfBenchPandasInProcess/OutOfProcess.test (PANDAS) and UdfBenchInProcess/OutOfProcess.test (per row). Rows per call: with the default 4 KB operator buffer, about 13 rows of artifacts per call (3,778 calls for 48,448 rows, both executions); 64 KB gives about 200, 256 KB about 800, so the PANDAS runs use 320 KB (about 1,000 rows, as Flink). The per-row runs with 4 KB and 320 KB. OUT_OF_PROCESS with the default protocol ARROW_IPC.
- Flink: PyFlink 2.3.0, Python 3.12.15, pandas 2.2.3 (PyFlink requires < 2.3), parallelism 1, defaults (Arrow batch 1,000 rows, bundle 1,000), `flink/udfbench_flink.py [--pandas]`.
- All on CPUs 8-15, one after another, each part started at load below 6 (`run_all.sh`, `run_all.log`), 2 rounds, best of.

**Result** (µs per row):

| UDF | NES IP row 4K | IP row 320K | IP pandas | NES OOP row 4K | OOP row 320K | OOP pandas | Flink thread row | thread pandas (INVALID: process mode) | Flink process row | process pandas |
|---|---|---|---|---|---|---|---|---|---|---|
| lowerize | 3.95 | 2.97 | 3.92 | 9.43 | 1.63 | 2.24 | 4.16 | 12.40 | 10.83 | 11.74 |
| extractyear | 4.56 | 3.22 | 8.09 | 9.14 | 1.48 | 5.25 | 4.19 | 16.70 | 10.20 | 17.47 |
| extractmonth | 4.43 | 3.34 | 9.48 | 9.05 | 1.57 | 6.41 | 4.62 | 20.83 | 10.33 | 20.65 |
| extractday | 4.64 | 3.23 | 6.92 | 8.67 | 1.61 | 4.22 | 3.16 | 15.75 | 10.41 | 15.81 |

- For these cheap string UDFs, the vectorized versions are slower than per row in every system: the per-row Python code is 1-3 µs, and the pandas versions do several passes (count, split, regex check, where) with intermediate Series per batch.
- NES pandas against Flink pandas (process mode, the only mode in which Flink runs Pandas UDFs): IN_PROCESS 2.2-3.0x faster, OUT_OF_PROCESS 3.2-5.2x faster. (Corrected 2026-12-08: the first version compared IN_PROCESS with the invalid "thread pandas" column.) Flink's Pandas UDFs also have a large fixed cost per job (tiny run about 13.5 s instead of 2 s). Not separated: part of the difference can be pandas 3.1.1 (Arrow strings) against 2.2.3.
- NES OUT_OF_PROCESS per row gains most from larger buffers: 8.7-9.4 µs at 4 KB, 1.5-1.6 µs at 320 KB, which is the fastest CPython variant here, also faster than IN_PROCESS (3.0-3.3 µs). With large batches, the cost per batch (one round trip to the process) is spread over many rows, and the UDF process works in parallel with the worker thread, so wall time per row falls below the per-row cost of one CPU. IN_PROCESS per row also gains (4.4-4.6 to 3.0-3.3 µs).

**Not covered.** CPU time (OUT_OF_PROCESS uses a second CPU), numeric UDFs where pandas should pay (log_10, converttoeuro: need a larger charges table), the raw and shared-memory protocols with PANDAS, the same pandas version in both systems, Flink with larger Arrow batches.
