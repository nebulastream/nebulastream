## E173: Codon compile cache, repeated (2026-12-05)

**Index row.** E173 | 2026-12-05 | Codon compile cache repeated (runner + systests); why compiler mode is slower with a full cache | 591f03242b | cache.png

**Question.** The chart of 2026-11-28 (`/data-ssd/lukas/kaggle-nfl/m3/plots/compile_cache.png`) showed the UDF systests with a full cache at 57 s in interpreter mode but 88 s in compiler mode. The runner part was a single run per value. Are the values stable, and where do the extra 31 s of compiler mode come from?

**Setup.** NES 591f03242b, relwithdebinfo (systest and runner rebuilt at this commit).
- Runner (`results/E173/cache_runner.py`, `runner.jsonl`, `runner.log`): cases empty, numpy_small, whole_port and assign_window of `cases/compile` (E172), PYTHON_COMPAT, pinned to CPU 8. Per round and case: a new empty cache directory (XDG_CACHE_HOME), one run that compiles, two runs that load the entry. 3 rounds. The old M3 measurement script and its input rows were lost (scratchpad), so `whole_port` replaces the M3 port and the rows are one value; the old "whole run" included about 70 s of row processing.
- Systests (`results/E173/cache_systest.sh`, `systest.jsonl`, `sys_*.log`): `nes-systests/udf` without the large group (389 timed queries), CPUs 64-127, default concurrency. Per round: empty cache, interpreter (fills it), interpreter, compiler; empty cache, compiler (fills it), compiler. 2 rounds. Control: `nes-systests/function` (222 queries, no UDF), both modes, 4 rounds (`fn_*.log`).

**Result.**

| Runner (mean) | Compile or load | JIT | Process |
|---|---|---|---|
| empty, empty cache / hit | 1.68 s / 0.22 s | 0.03 s | 2.0 s / 0.3 s |
| numpy_small | 7.65 s / 0.22 s | 0.21 s | 9.3 s / 0.5 s |
| whole_port | 44.8 s / 0.35 s | 15.3 s | 62.9 s / 15.8 s |
| assign_window | 46.9 s / 0.36 s | 16.9 s | 66.8 s / 17.3 s |

Every value varies by less than 2 % between rounds. Cache entries: 21 MB (whole_port), 23 MB (assign_window). A hit skips the stdlib setup, the compile and the base-state import; the JIT is not cached and stays at 15-17 s for the large UDFs. A hit costs at least 0.22 s, also for the empty UDF.

| Systests (mean of 2-4 runs) | Interpreter | Compiler |
|---|---|---|
| UDF tests, empty cache (90 compiles, 5 hits) | 150 s (149.5, 151.4) | 189 s (188.5, 189.8) |
| UDF tests, cache hit (95 hits) | 55 s (55.3, 54.2) | 93 s (92.2, 93.8, 93.2, 92.7) |
| function tests, no UDF | 15.6 s (15.2, 16.0, 15.6) | 42.7 s (42.8, 43.0, 42.5, 42.4) |

The same 6 known UDF failures in every run (NumbaInline, PythonUdfIrisClassification:1/2, ...Iree:1/2, PythonUdfVenv:1; missing modules in the venv). The first interpreter run of the function tests took 42.9 s and was repeated (3 repeats: 15-16 s); it is left out.

**Explanation.**
- The cache saves the same amount in both modes: 95-96 s for 90 compiles.
- The extra time of compiler mode is not caused by the UDFs or the cache. With a full cache the median query takes 358 ms in compiler mode against 244 ms in interpreter mode. 30 of the 38 s come from `RealUdfsOutOfProcess` (210 queries), which use no Codon at all. The function tests without any UDF show the same cost: +27 s for 222 queries, about 0.12 s per query. This is the query compile (Nautilus) of compiler mode.
- The old runner values (48.3 s compile, 16.5 s JIT, 0.17 s load) agree with today's within the differences of the cases and commits.

**Not covered.** The query compile time of compiler mode was not split into its phases. The JIT of cached UDFs (15-17 s for the large ones) remains the largest cost of a restart.
