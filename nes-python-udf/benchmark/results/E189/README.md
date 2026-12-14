# E189: JIT compile time and time to full speed of Babelfish and PyPy

- Harness commit 34404c29b4 (claude/cow-module-state), Babelfish b11441a (graalvm-25), GraalVM 25, PyPy 7.3.20 (/usr/bin/pypy3).
- Run: `run_all.sh` (13:55–16:17 on 2026-12-14), CPUs 8–15, one process at a time, each part after 60 s of quiet CPUs.
  Rerun of the default UDFBench Babelfish part (16:23–16:31, `run.py --experiment E189/udfbench-babelfish-rerun ... --trace`),
  because the first run overlapped a NES build on the machine (load average up to 24). The rerun agrees within about 10 % per UDF;
  the chart uses the rerun.
- Cases: the E184 Babelfish sample (78 synthetic cases, 300 rows each); forced Babelfish: every third of them (26).
  UDFBench: the 25 scalar UDFs on the tiny data.
- Forced early compile:
  - Truffle: `BackgroundCompilation=false, MultiTier=false, SingleTierCompilationThreshold=100, OSRCompilationThreshold=1000`.
    `CompileImmediately=true` was rejected by the case runner (error at the first execute), so it is not used.
  - PyPy: `--jit threshold=1,function_threshold=1,trace_eagerness=1`.

## Definitions

- Babelfish Graal compile time: the sum of the `opt done` times of `engine.TraceCompilation` (Graal's compiler threads, in the background).
- Babelfish time to full speed: setup (context, Python code, query) + (first round − median round).
- PyPy JIT compile time: tracing + backend time of `pypyjit.get_stats_snapshot()`, in the thread that runs the UDF.
- PyPy time to full speed: setup (imports, UDF module, rows) + (first pass − median pass).
  The setup includes loading the rows (UDFBench about 0.1–0.3 s). With threshold=1, PyPy also traces this code (about 4 s).

## Results (medians)

| | Synthetic | UDFBench |
|---|---|---|
| Codon (Patched) compile (E154 / E178) | 1.73 s | 2.05 s |
| Numba compile (E152 / E152-nes-numba) | 3.75 s | 11.0 s |
| LPython compile (E184 / E80) | 0.051 s | 0.10 s |
| HiPy compile + first query (E184) | 0.59 s | – |
| Babelfish, Graal compile time | 5.6 s | 5.5 s (mean 18.4 s; stem 97 s) |
| Babelfish, time to full speed | 5.5 s | 7.5 s |
| Babelfish, forced, time to full speed | 15.7 s (2 of 26 timeouts) | 140 s (stem: timeout 900 s) |
| PyPy, JIT compile time | 0.016 s | 0.030 s (max 0.40 s, stem) |
| PyPy, time to full speed | 0.060 s | 0.27 s |
| PyPy, forced, time to full speed | 3.5 s | 4.4 s (JIT compile about 10.5 s, about 1,000 loops) |

- A forced early compile is slower for both JITs. Truffle compiles from node profiles that are still empty: the code is invalidated
  and compiled again many times (UDFBench clean: 300 invalidations). PyPy traces its own start-up code too.
- Chart: `jit-compile-time.png` (`uv run chart.py`).
