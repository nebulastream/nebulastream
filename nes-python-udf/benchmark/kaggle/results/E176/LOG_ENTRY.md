## E176: debug information of removed globals removed from Codon UDF modules (2026-12-07)

**Index row.** E176 | 2026-12-07 | Prune the compile units' global lists after O1: UDF bitcode -20 to -61 %, UDF systests with a full cache 55 -> 43 s (interpreter) and 93 -> 83 s (compiler), cache 93 -> 34 MB; no effect on the Kaggle port | 37afb51903, 3ca66a0829 | strip.png

**Question.** E175 showed that 70-90 % of a UDF's bitcode is debug information, mostly entries of globals that NES had removed. Does removing it help?

**Change.**
- First try (not kept): StripDeadDebugInfo after GlobalDCE, before O1. Almost no effect (DIGlobalVariable 517 -> 498 for the small UDF), because most globals are removed by O1.
- 37afb51903: StripDeadDebugInfo after O1, then each compile unit keeps only the entries of globals that still exist. StripDeadDebugInfo alone kept 190 of 207 entries of the small UDF: O1 had folded those globals to a constant (`DW_OP_constu 0`), and LLVM keeps such entries.
- 3ca66a0829: the pruning only. StripDeadDebugInfo removed no subprograms (57/323/399 before and after), so the result is the same (cache entries 115-731 KB, as with 37afb51903).

**Setup.** relwithdebinfo. Bitcode: one chart_order run with the compile cache on, llvm-bcanalyzer and llvm-dis on the pipeline bitcode (`bitcode_sizes.json`). Compile phases: chart_order and re_late of E175, 1 warm-up and 5 runs (`run.py`, `order.jsonl`, `order.log`; a first set during another user's build, load average 130, was discarded). UDF systests: `cache_systest.sh` (copy of E173), 2 rounds (`systest.jsonl`, `sys_*.log`). Runner: `cache_runner.py` (copy of E173), numpy_small and whole_port, 3 rounds (`runner.jsonl`; a disturbed set was discarded), and an A/B test of whole_port right after each other, built without and with the pruning call (`runner_ab_off.*`, `runner_ab_on.*`). Order, systests and runner at 37afb51903 (with the wip size line e4f1144ee6), A/B at 3ca66a0829.

**Result.**

| UDF (chart_order) | bitcode before | after | debug info before | after | DIGlobalVariable |
|---|---|---|---|---|---|
| small | 100 KB | 39 KB | 91 KB | 30 KB | 517 -> 17 |
| title-case | 205 KB | 135 KB | 163 KB | 95 KB | -> 15 |
| re | 427 KB | 344 KB | 290 KB | 211 KB | -> 15 |
| numpy (first) | 455 KB | 264 KB | 367 KB | 180 KB | 1161 -> 15 |
| numpy (second) | 580 KB | 302 KB | 473 KB | 202 KB | 1779 -> 15 |

| UDF systests (389 queries) | before (E173) | after |
|---|---|---|
| interpreter, empty cache | 150 s | 134 s (135.7, 133.3) |
| interpreter, cache hit | 55 s | 43 s (43.5, 43.1) |
| compiler, empty cache | 189 s | 173 s (174.7, 172.2) |
| compiler, cache hit | 93 s | 83 s (85.9, 82.1, 82.5, 82.6) |
| compile cache | 93 MB | 34 MB |

The same 6 failures as in E173 in every run. They come from how the script runs the tests: NumbaInline needs worker.python_udf.numba_python, and PythonUdfIrisClassification:1/2, PythonUdfIrisClassificationIree:1/2 and PythonUdfVenv:1 select their own venv, which does not take effect in a worker that already uses the systest venv (ModuleNotFoundError).

Codon compile in one worker: later UDFs 35-47 ms faster (bitcode write, read and NES cleanup 57 -> 10 ms for the small UDF again, 149 -> 93 ms for the second numpy UDF); the first UDFs are unchanged.

Kaggle port (whole_port, runner): the A/B test shows no difference: compile 45.65 s without and 45.49 s with the pruning, JIT 15.2-15.4 s in both, cache entry 21.1 -> 20.6 MB (its bitcode is mostly code). The earlier difference to E173 (44.8 s) is drift between days, not the change. With StripDeadDebugInfo (37afb51903), "LLVM optimize" was 0.17 s higher than with the pruning only.

**Explanation.** Most of the gain is outside the Codon compile: each query that uses a UDF links the UDF bitcode into its pipeline (compiler mode) or JIT-compiles the interpreter module (interpreter mode), and both handle less metadata now. The systests consist of small UDFs, where the dead debug information was up to 90 % of the module.

**Not covered.** The query compile per phase (Nautilus) was not split, so the gain per query is known only from the wall time. Debugging a UDF in gdb with the pruned debug information was not tried; the entries of existing globals, the subprograms and the line information stay.
