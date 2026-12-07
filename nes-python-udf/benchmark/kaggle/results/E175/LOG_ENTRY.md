## E175: why later UDFs in one process need more time in the LLVM steps (2026-12-07)

**Index row.** E175 | 2026-12-07 | Codon compiles in one process in the order of the earlier phase chart, with module sizes: numpy in the base state makes the base module 4x larger, so link and LLVM IR cost ~0.15 s more per UDF; the second numpy UDF optimizes 21 % more code | e4f1144ee6 | llvm_steps.png, phases.png

**Question.** In the earlier chart "Codon compile time per UDF, by phase" (seven compiles in one worker), several phases were larger for a later UDF than for the first one: "IR to LLVM + link base" and "LLVM O1" of the second numpy UDF, and "IR to LLVM + link base" of the title-case and small UDFs after numpy. Why?

**Setup.** NES e4f1144ee6: a temporary log line ("[PythonUDF] Sizes of ...", wip commit) with the LLVM functions and instructions after each step (cell, linked, kept, after O1), the base bitcode size, the Codon IR node count, and timers inside the link step. relwithdebinfo, systest, CPUs 8-11, compile cache off, PYTHON_COMPAT. `chart_order.test`: empty, title, re_udf, numpy_small, numpy_small2, title, empty (new cases title.py and re_udf.py in `cases/compile`). 1 warm-up and 5 runs (`run.py`, `order.jsonl`, `order.log`); totals within ±0.05 s. A separate run wrote the names of the cell functions (`cells/`, a temporary dump, not committed in NES).

**Result** (mean of 5 runs):

| UDF | base bitcode | cell functions / instructions | linked | kept | base link | LLVM IR | O1 | total |
|---|---|---|---|---|---|---|---|---|
| 1 small | 0.24 MB | 553 / 6.3k | 721 | 511 / 7.0k | 15 ms | 38 ms | 53 ms | 1.56 s |
| 2 title | 0.32 MB | 573 / 6.7k | 760 | 526 / 7.4k | 16 ms | 44 ms | 266 ms | 0.91 s |
| 3 re | 0.32 MB | 739 / 12.3k | 926 | 695 / 12.9k | 18 ms | 66 ms | 939 ms | 2.20 s |
| 4 numpy (first) | 0.33 MB | 1313 / 15.2k | 1508 | 1160 / 15.6k | 20 ms | 111 ms | 466 ms | 6.97 s |
| 5 numpy B (second) | 1.32 MB | 1220 / 13.3k | 2198 | 1385 / 18.8k | 94 ms | 101 ms | 591 ms | 1.30 s |
| 6 title again | 1.32 MB | 1132 / 11.5k | 2110 | 526 / 7.4k | 86 ms | 96 ms | 288 ms | 0.74 s |
| 7 small again | 1.32 MB | 1112 / 11.0k | 2090 | 506 / 7.0k | 87 ms | 92 ms | 62 ms | 0.44 s |

**Explanation.**
- **Link.** After the first numpy UDF, the base module grows from 0.33 MB to 1.32 MB of bitcode. Every later compile reads it (lazy) and links about 980 functions from it instead of about 190, so the base link costs 86-94 ms instead of 15-20 ms, also for UDFs that do not use numpy.
- **LLVM IR.** After numpy, the cell module of a small UDF has twice as many functions (1112 instead of 553). The 565 extra functions are the constructors of numpy's module-level objects (UnaryUFunc/BinaryUFunc.__new__ for each ufunc, Partial.__new__, Tuple.__new__, and Import.__new__/_set_loaded for 36 modules). Codon emits them again in every cell, and keepOnlyWhatEntryUses removes them all. This costs about 50 ms per compile.
- **O1 of the second numpy UDF.** Its module has 21 % more instructions after removing the unused functions (18.8k against 15.6k), so O1 takes 27 % longer (591 against 466 ms). Its numpy code and module initializer come from the base module, which extendBase compiled for all later UDFs. In the first numpy UDF, they are part of the UDF's own cell. Which of the extra functions remain was not examined.
- **O1 of title again** is 8 % slower (288 against 266 ms) with the same kept size. Not explained.
- Before numpy, the title and re UDFs need much O1 time because of their own code (str.title, the regular expression engine), not because of their position.
- **Net effect:** the second numpy UDF is still 5.7 s faster than the first. Small UDFs after numpy are faster overall (type check 0.02-0.04 s instead of 0.24 s, E174), although their LLVM steps take about 0.15 s more.

**Not covered.** Whether Codon can skip the re-emitted constructors (a fork change), and which base functions make the second numpy module larger.

**Chart of all phases.** `phases.png` (`phases_chart.py`) draws the same seven compiles in the layout of the earlier chart "Codon compile time per UDF, by phase" (full scale and zoom to 1.6 s). The earlier groups are split:
- "restore the compiler state": Codon's type-checker state goes back to the snapshot of the base state, and the IR nodes and IR types of the UDF are removed (24-160 ms; 160 ms after the first numpy UDF, which added the most).
- "NES cleanup of the module": NES reads Codon's bitcode back, redirects stdout loads, makes the module state per pipeline, adds the interpreter entry, internalizes all symbols except the entry point and checks the remaining external symbols (4-31 ms).
- "bitcode write + read": Codon's module written as bitcode, read again by NES, and the pipeline and interpreter modules written again (15-117 ms, growing with the module).
- "stdlib load": 0.88 s, only in the first UDF.
- "not listed by NES": the time between NES's timers (4-24 ms).

**Follow-up 1: what the bitcode holds.** One run of chart_order with the compile cache on (entries hold the final pipeline and interpreter bitcode; title and small again were cache hits). llvm-bcanalyzer and llvm-dis on the pipeline bitcode:

| UDF | bitcode | metadata (debug info) | defined functions | DISubprogram | DIGlobalVariable | IR globals |
|---|---|---|---|---|---|---|
| small (first) | 100 KB | 91 KB | 10 | 57 | 517 | 4 |
| numpy (first) | 455 KB | 367 KB | 96 | 323 | 1161 | 40 |
| numpy (second) | 580 KB | 473 KB | 103 | 399 | 1779 | 40 |

70-90 % of each bitcode is debug information. Each linked module (the cell and each needed base cell) brings its own DICompileUnit, and its `globals:` list keeps a DIGlobalVariable for each global of that module, also after keepOnlyWhatEntryUses removed the global. These keep their types alive (2860 DICompositeType in the second numpy UDF). So NES writes, reads and passes on debug information for globals that no longer exist, and this grows with the base state. LLVM's StripDeadDebugInfo pass (or pruning the `globals:` lists after keepOnlyWhatEntryUses) would remove it. Not tried.

**Follow-up 2: re after numpy.** `re_late.test`: empty, title, numpy_small, re_udf, numpy_small2; 1 warm-up and 5 runs (`order.jsonl`, `re_late.log`).

| re_udf | total | parse | base import | LLVM IR + link | O1 | restore |
|---|---|---|---|---|---|---|
| position 3, before numpy | 2.20 s | 454 ms | 143 ms | 92 ms | 939 ms | 54 ms |
| position 4, after numpy | 2.27 s | 198 ms | 0 | 227 ms | 1241 ms | 89 ms |

numpy imports re, so after numpy re is already in the base state: the UDF saves parse and base import, but its re code now comes from the base module, so link and O1 grow (O1 +32 %), as for the second numpy UDF. The total stays about the same. The phase chart therefore depends on the order of the UDFs.
