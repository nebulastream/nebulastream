## E172: Codon compile time by phase, repeated with timers for all phases (2026-12-05)

**Question.** The earlier charts of the compile time (M3 phase chart, compile-time reduction) had parts that changed without an explanation: "not listed by NES" (about 20 s for the whole port), and "other compile work" (19, 16, 17, 10 s over the fork commits).

**Cause.** NES timed only parse, compile and LLVM optimize in Codon, and cleanup and bitcode after it. These steps had no timer: the setup of the persistent Codon compiler (the stdlib, once per process), the return to the base state after the UDF (`restore`, with `removeTypes`), the import of the UDF's new modules into the base state (`extend base`), Codon's bitcode write and NES's bitcode read. NES 18d20c68fb adds a second log line with all phases. The phases now add up to the total within 0.5 s.

**Setup.** NES 56802b4bcd, relwithdebinfo, `nes-python-udf-runner`, PYTHON_COMPAT, compile cache off, one fresh process per run, pinned to CPU 8. Six cases in `cases/compile`, one warm-up run and 5 measured runs each (`results/E172/compile_phases.py`, `phases.jsonl`, chart `phases.png`).

| Case | Total with JIT | Range | Stdlib setup | Parse + type check | IR passes | LLVM opt | Base state (restore + import) | JIT |
|---|---|---|---|---|---|---|---|---|
| empty | 1.6 s | 1.6-1.7 | 0.89 | 0.24 | 0.19 | 0.06 | 0.11 | 0.03 |
| numpy | 7.9 s | 7.8-8.0 | 0.87 | 2.66 | 0.51 | 0.45 | 2.93 | 0.22 |
| numpy + SciPy solver | 8.7 s | 8.6-8.7 | 0.85 | 2.80 | 0.70 | 0.73 | 2.91 | 0.38 |
| port imported, nothing called | 7.3 s | 7.3-7.4 | 0.85 | 2.59 | 0.29 | 0.28 | 2.89 | 0.18 |
| whole port | 59.8 s | 59.5-60.0 | 0.87 | 11.35 | 11.32 | 12.68 | 3.42 | 15.08 |
| assign_window (today's query) | 62.9 s | 62.3-63.3 | 0.87 | 11.55 | 11.68 | 13.24 | 3.43 | 16.46 |

**Results.**
- The measurement is stable: the totals vary by 1-2 % over 5 runs, each phase by less than 3 %.
- The grey "not listed by NES" part of the old phase chart is the stdlib setup (0.9 s) and the import of new modules into the base state (about 2.9 s with numpy). Bitcode write, read and cleanup add 3.3 s for the large UDFs.
- The base-state import parses and type checks the imported modules a second time (numpy: 2.66 s in the UDF, then 2.8 s in `extend base`). This only helps when the same process compiles more UDFs later. In a process that compiles one UDF, it costs about 35 % of a small numpy UDF's compile time.
- The changes of "other compile work" in the reduction chart come from `restore` (the 7 s `removeTypes` fix) and from these unlisted steps. Those runs were single runs, so steps of about 1 s (73 -> 74 s) were within their spread. Not repeated with the old fork commits (each needs a Codon and NES rebuild).
- Not covered: the E120 step of the UDFBench cases (history chart).
