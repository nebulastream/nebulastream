## E190: Codon compile phases explained with probes, LLVM debug information on and off (2026-12-14)

**Index row.** E190 | 2026-12-14 | Seven Codon compiles in one worker with counters per phase, debug information on and off: without it 45-236 ms faster per UDF (link, O1, bitcode); the slow restore of the second UDF is a page-fault effect of its position | 5548776873, f95b988461 (WIP probes), results 19ec1b0567 | phases.png

**Question.**
1. Every phase change between the UDFs of the E177 phase chart must have a cause. Which changes are real (outside the spread of the runs), and what causes each?
2. All earlier compile experiments ran with LLVM debug information (NES sets `setDebug(true)` and `preserveDebugInfo = true`). How much of the compile time is debug information?

**Change (WIP, to be reverted).**
- 5548776873: probes in the compile statistics (`probes` in the JSON line): type checker cache before and after the type check (functions, function realizations, classes, class realizations), base IR nodes, debug information per module stage (compile units, subprograms, global variables, types, declarations), restore split into cache copy, IR node removal and type removal, with counts.
- `NES_CODON_DEBUG_INFO=0`: Codon always emits debug information (`setDebug` only changes the "optimized" flag of the compile unit and the O0/O3 choice, which NES does not use). So NES strips it with `llvm::StripDebugInfo` right after Codon emits each module: the stdlib, each base extension and each UDF cell. The check against function-local imports reads the debug information, so it does not run in this mode (no case here has such imports).
- f95b988461: minor page faults per phase (`faults: <phase>`) and in the cache copy of restore.

**Setup.** NES at the WIP commits, relwithdebinfo, systest, compile cache off, PYTHON_COMPAT. `chart_order.test` (order of E175/E177: empty, title, re_udf, numpy_small, numpy_small2, title, empty). `run.sh`: 10 rounds, each one `compile_order.py --runs 1` with debug information on, then off (each invocation 1 warm-up + 1 measured run), pinned to CPUs 16-19 (CPUs 8-15 were busy with the E189 benchmark of another session; 16-31 were idle, checked before the run). Load average under 1.5 during the run (`uptime.txt`). Records: `order_on.jsonl`, `order_off.jsonl`; `analyze.py` (summary.json, phases.png), `table.py` (median, range, direction). Page faults: `faults.jsonl`, 3 runs each of chart_order.test and `title_third.test` (empty, empty, title) at f95b988461, debug information on.

**Rule for "changed".** A phase counts as changed against the UDF before it only if the ranges of the 10 runs do not overlap. All phases vary by less than 3 % between runs, except one effect: in about half of the runs a one-off 15-20 ms of page faults (heap growth) lands in LLVM IR, link base or link other of the title UDF (and of title again). The tables give medians.

**Result 1: causes per phase** (debug information on, median of 10 runs, ms).

| UDF (total) | parse + type check | Codon IR passes | LLVM IR | link base | LLVM O1 | restore | extend base | bitcode + cleanup |
|---|---|---|---|---|---|---|---|---|
| small (1509) | 229: 355 new function realizations | 163: 1056 new IR nodes | 36: 2353 IR nodes | 15: base 0.24 MB | 50 | 25 (copy 20) | 105: nes_compat | 10: 39 KB |
| title (868) | 227 =: 356 realizations | 177 ↑: 1081 new nodes (+14 ms not explained) | 46 =: 37-38 without the page-fault event | 15: base 0.32 MB | 259 ↑: str.title, 1095 instructions remain after O1 against 142 | 79 ↑: 23k page faults in the copy (position 2, see below) | 0 | 41 ↑: 135 KB |
| re (2144) | 440 ↑: re new, 531 realizations | 382 ↑: 1852 new nodes | 58 ↑: 3198 nodes | 15 = | 924 ↑: regex engine, 3.5k instructions remain | 56 ↓: 10k faults | 141: re | 92 ↑: 344 KB |
| numpy (6755) | 2632 ↑: numpy and 4 more modules, 3958 new functions, 1157 realizations, 221k faults | 494 ↑: 4536 new nodes | 108 ↑: 5948 nodes | 18 ↑: base 0.33 MB | 434 ↓: no regex engine, 1.9k instructions remain | 116 ↑: largest cache (7908 functions), copy 95 ms, type removal 13 ms | 2850: numpy again for the base state, 212k faults | 65 ↓: 264 KB |
| numpy again (1197) | 109 ↓: numpy in the base, 137 realizations | 134 ↓: 509 new nodes | 99 ↓: 5510 nodes | 90 ↑: base 1.32 MB, 978 functions linked from it | 558 ↑: numpy code from the base, 18.8k instructions kept against 15.6k | 60 ↓: copy 50 ms | 0 | 87 ↑: 302 KB |
| title again (708) | 36 ↓: 49 realizations (first time 356) | 46 ↓: 153 new nodes | 108 =: 92-94 without the page-fault event | 82 ↓: same base, smaller cell (1132 against 1220 functions) | 272 ↓: title code again; +5 % against title first comes from debug information (off: 237 against 247) | 72 ↑: 5.3k faults in the copy | 0 | 40 ↓: 135 KB |
| small again (396) | 21 ↓: 29 realizations (first time 355) | 33 ↓: 80 new nodes | 90 ↓: 5081 nodes | 84 = | 52 ↓: same code as the first time | 60 ↓: copy 51 ms, snapshot 2x larger than at the first UDF | 0 | 10 ↓: 34 KB |

- **Type check** follows the new realizations: 0.64-0.83 ms per new function realization for all UDFs without new modules. After numpy, the base already holds 1335 function realizations (373 at the start), which includes the generic stdlib functions that the small and title UDFs need. This confirms the guess of E174.
- **Codon IR passes** follow the new IR nodes (UDF nodes, not base nodes).
- **LLVM IR** follows all Codon IR nodes of the module, base included (about 18 µs per node): Codon's LLVM visitor walks the whole IR module for each cell.
- **Link base** follows the size of the base bitcode.
- **Restore** is mostly the copy of the type checker cache from the snapshot. Its time follows the size of the snapshot (20 ms with the stdlib, 50 ms with numpy) plus page faults. The slow restore of the title UDF (79 ms, 23k faults) is a position effect: in `title_third.test` the empty UDF at position 2 has the same copy time (66 ms, 23k faults), and title at position 3 needs 23 ms (8 faults).
- **Not explained:** the +14 ms of Codon IR passes of title against small (nodes +2 %), and the page-fault event of the title UDF (it lands in a different phase in each run).

**Result 2: debug information off.**

| UDF | total on | total off | saved | link base on/off | LLVM O1 on/off | bitcode + cleanup on/off | extend base on/off |
|---|---|---|---|---|---|---|---|
| small | 1509 | 1464 | 45 | 15 / 6 | 50 / 42 | 10 / 2 | 105 / 92 |
| title | 868 | 796 | 72 | 15 / 6 | 259 / 247 | 41 / 9 | |
| re | 2144 | 1953 | 191 | 15 / 7 | 924 / 840 | 92 / 23 | 141 / 129 |
| numpy | 6755 | 6569 | 186 | 18 / 7 | 434 / 386 | 65 / 15 | 2850 / 2800 |
| numpy again | 1197 | 961 | 236 | 90 / 28 | 558 / 485 | 87 / 20 | |
| title again | 708 | 524 | 184 | 82 / 23 | 272 / 237 | 40 / 9 | |
| small again | 396 | 293 | 103 | 84 / 25 | 52 / 41 | 10 / 2 | |

- Base bitcode 0.11-0.51 MB instead of 0.24-1.32 MB. Pipeline bitcode 6-85 KB instead of 34-344 KB (-80 %).
- Unchanged: stdlib load, parse + type check, Codon IR passes, LLVM IR, restore. Codon still emits the debug information in "LLVM IR". Only a Codon fork change can show that cost; the strip itself takes under 1 ms.
- Later UDFs gain most (-26 % for title again and small again), because the base module with numpy carried the debug information of all base cells.

**Not covered.** Codon's cost to emit debug information. The effect on query compile time (Nautilus links less metadata) and on steady-state throughput (expected none). Debugging UDFs in gdb without debug information (no Python line numbers). Turning debug information off for production would need the function-local import check to work without it.
