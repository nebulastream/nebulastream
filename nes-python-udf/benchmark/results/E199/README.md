# E199: Tuplex 0.3.6 on the coverage sets

- Harness commit 4def27a654 (claude/cow-module-state); the error records of tuplex_case.py name their UDF since the commit
  that adds this file (rerun of `stem` only, both variants, records put into udfbench-tuplex.jsonl).
- Tuplex 0.3.6 (PyPI wheel, latest release, December 2023), CPython 3.11.17, `uv venv -p 3.11 /tmp/E199-tuplex-venv`.
  `tuplex.Context(executorCount=0, driverMemory=1G)`, other options default (sample-based tracing as Tuplex does it).
- Run: `run.sh` (11:32–11:49 on 2026-12-15), CPUs 36–39, `numactl --membind=2`, after 60 s of quiet CPUs. Synthetic: 4
  cases at a time; UDFBench: one at a time. One process per UDF.
- Cases: the 222 builtins (gen_builtins.py) and 80 programs of the coverage chart, compared with CPython by codon_diff.py.
  `--ascii-rows`: only rows whose str values are ASCII without NUL (median 74 of 300 rows). Tuplex 0.3.6 fails the whole
  query on any other str value ("corrupted memory found. Could not extract varlen string"), so with the rows of the other
  systems it compiles nearly nothing. UDFBench: the 25 scalar UDFs on the tiny data, unchanged, and without type annotations
  ("stripped"), because Tuplex does not parse annotations.

## Definitions

- Compiled: Tuplex logged no "using fallback", no "could not parse provided code" and no error.
- Fallback: Tuplex runs the pickled UDF in CPython.
- Compile time: the `map()` call (tracing of the sample, typing) + Tuplex's total_compilation_time (logical optimization,
  LLVM optimization and code generation). `tuplex.Context` costs 4.1 s once per process and is not in it.
- Tuplex drops a row whose call raises; tuplex_case.py aligns the results with the CPython rows (`aligned`).

## Results (summary.txt, outcomes.png: `uv run chart.py`)

| Corpus | Compiled, equal | Compiled, other result | CPython fallback | Rejected | Crash |
|---|---|---|---|---|---|
| Synthetic builtins (222) | 78 | 56 | 7 | 52 | 29 |
| Synthetic programs (80) | 4 | 1 | 12 | 20 | 43 |
| UDFBench unchanged (25) | 0 | 0 | 24 | 1 | 0 |
| UDFBench without annotations (25) | 0 | 0 | 5 | 2 | 18 |

- Compile time of the 139 compiled synthetic cases: median 59 ms, max 131 ms.
- Causes seen in the logs: type annotations ("no support for error annotations"), `try/except` (segfault), generators,
  keyword arguments, nested functions, f-strings, calls of other functions of the module (fallback). `stem`: the source
  extraction fails (IndentationError).
- Many "other result" cases are float formatting: `str(float)` gives `%g` (`0.285714` for `0.2857142857142857`).
