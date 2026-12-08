## E180: numeric UDFs per row and vectorized (pandas) in NES and PyFlink (2026-12-08)

**Index row.** E180 | 2026-12-08 | log_10 and converttoeuro on a 100x/1,000x charges table, per row and with pandas, NES and PyFlink: pandas pays only for the purely numeric log_10 (NES IN_PROCESS 1.59 -> 0.94 µs); NES variants 1.7-21x faster than the matching Flink variants; NES and Flink without a UDF cost about the same (0.6-0.7 and 0.5-0.6 µs). PARTLY INVALID: "Flink thread pandas" is process mode (corrected 2026-12-08) | 13f529ddce, b8acb5401e | numeric_cost_per_row.png

**INVALID: the values "Flink thread pandas" (found 2026-12-08).** PyFlink thread mode does not run Pandas UDFs. Flink falls back to process mode without a message (probe UDF: `/proc/self/exe` is `java` for a per-row UDF in thread mode, `python3.12` for a Pandas UDF in thread mode). The values 5.96 and 10.21 µs are a second measurement of Flink process pandas (6.11 and 9.50 µs), so they show only the run-to-run spread (2-7 %). The chart leaves them out. The conclusions below are corrected: the first version said that pandas is slower in Flink thread mode for converttoeuro, and compared NES IN_PROCESS pandas with Flink thread pandas. The Flink thread per-row values are valid.

**Question.** E179 left out the numeric UDFs, where vectorization should pay, because their table has 448 rows. Does pandas pay for them, in NES and in Flink?

**Setup.**
- Data: charges_big, artifact_charges written 100 times (tiny, 44,800 rows) and 1,000 times (x10, 448,000 rows) by `harness/make_udfbench_charges_large.sh`. All 448 source rows are EUR with positive amounts.
- UDFs: log_10, converttoeuro; vectorized versions in `udfbench_pandas.py`, equal to the originals on the table and on 7 rows with their odd cases (0, negative, NULL, empty and unknown currency, `$`, 1e300) with pandas 2.2.3 and 3.1.1 (`flink/check_pandas_udfs.py`).
- Tests: `harness/make_udfbench_numeric_tests.py` generates UdfBenchNumeric{Codon,InProcess,OutOfProcess,PandasInProcess,PandasOutOfProcess,Baseline}.test.
- Rows per call on charges_big: 56 at 4 KB operator buffers, 448 at 32 KB, 896 at 64 KB; the PANDAS runs use 72 KB (about 1,000 rows, as Flink).
- NES 13f529ddce (repeat: b8acb5401e), settings as in E179 (venv udf-pandas, CPUs 8-15, one worker thread). Flink as in E179 (`udfbench_flink.py --test UdfBenchNumericInProcess.test [--pandas]`), and without a UDF `flink/flink_baseline.py` (dd098fff14, 8ca08452e6).
- `run_all.sh`: all variants, 2 rounds. The NES runs are short (x10 minus tiny is tenths of a second), so `repeat_nes.sh` repeated them twice with 5 rounds, with the baseline without UDF. The repeats agree with the first run within a few percent, except NES OUT_OF_PROCESS pandas log_10: 0.33 µs in the first run, 0.57 and 0.56 µs in the repeats; the chart uses the repeats. The Flink baseline varied from 0.43 to 0.97 µs with 2 rounds; with 5 rounds 0.61 and 0.46 µs.

**Result** (µs per row; NES: mean of the two repeats; Flink: run_all):

| Variant | log_10 | converttoeuro |
|---|---|---|
| NES without UDF (4 KB / 72 KB buffers) | 0.71 / 0.62 | (same source) |
| NES INLINE (Codon) | 0.77 | 1.15 |
| NES IN_PROCESS per row, 4 KB / 72 KB | 1.76 / 1.59 | 2.86 / 2.80 |
| NES IN_PROCESS pandas, 72 KB | 0.94 | 5.46 |
| NES OUT_OF_PROCESS per row, 4 KB / 72 KB | 1.36 / 0.49 | 2.96 / 1.00 |
| NES OUT_OF_PROCESS pandas, 72 KB | 0.56 | 2.26 |
| Flink without UDF | 0.46-0.61 | (same source) |
| Flink thread per row / pandas (INVALID: process mode) | 3.86 / ~~5.96~~ | 5.90 / ~~10.21~~ |
| Flink process per row / pandas | 10.14 / 6.11 | 11.41 / 9.50 |

- pandas pays only for log_10, the purely numeric UDF: NES IN_PROCESS 1.59 -> 0.94 µs, Flink process 10.1 -> 6.1 µs. For converttoeuro (a dictionary lookup of a string column and an object result), pandas is slower in NES IN_PROCESS (2.8 -> 5.5 µs) and in NES OUT_OF_PROCESS (1.0 -> 2.3 µs). In Flink process mode, pandas is faster (11.4 -> 9.5 µs), because the per-row path there is slow.
- Without a UDF, NES and Flink cost about the same per row here. With a UDF, the NES variants are 1.7-21x faster than the matching Flink variants: IN_PROCESS per row against thread mode per row 2.1-2.4x; OUT_OF_PROCESS per row against process mode per row 3.9-21x; NES pandas against Flink process pandas (the only Flink pandas mode): IN_PROCESS 1.7-6.5x, OUT_OF_PROCESS 4.2-11x.
- Codon adds about 0.1 µs (log_10) and 0.5 µs (converttoeuro) to the 0.7 µs of reading the source.
- NES OUT_OF_PROCESS with 72 KB buffers is below the baseline without a UDF (log_10 0.49 against 0.62 µs): reading, the UDF in its process and the sink run on different threads in parallel, so the wall time per row is less than the work of one thread. CPU time was not measured.

**Not covered.** CPU time, the pandas version difference (3.1.1 in NES, 2.2.3 in Flink), Flink with larger Arrow batches, the raw and shared-memory protocols with PANDAS, data with other currencies than EUR.
