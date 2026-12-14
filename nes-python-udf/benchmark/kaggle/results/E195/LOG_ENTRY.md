## E195: Cause of the +12 ms Codon IR passes of the title UDF: loop-driven dataflow analyses (2026-12-14)

**Index row.** E195 | 2026-12-14 | Codon pass timers (NES_CODON_DEBUG=t) and a profile scoped to the IR passes (perf with control FIFO, switched by gdb breakpoints on PassManager::run/runPass/runAnalysis) for the 7-UDF order, memory bound to one node. Title's passes 147 against 135 ms; extra time in reaching definitions (3x samples), capture analysis and constant folding, same 3 folding rounds: str.title's loop, not node count. Also: E191 phase chart and table without NUMA hint faults | binary 3e6dbee1f7, no code change | E191/phases_membind.png

**Question.** Without NUMA hint faults (E191 membind), one phase change in the 7-UDF order still had no cause: the Codon IR passes of title take 14 ms more than those of small with only 2 % more new IR nodes (1081 against 1056). Where does the time go?

**Setup.** Build and test file of the shared checkout (binary 3e6dbee1f7), compile cache off, `numactl --membind=1`, CPUs 16-19.
- `run.sh`: 3 processes with `NES_CODON_DEBUG=t` (Codon's own timers per IR pass and analysis, 1 ms resolution). Output `out_*.txt`, stats `stats_*.jsonl`.
- `scoped_perf.sh` + `scope.py`: perf records only while `codon::ir::transform::PassManager::run` runs (`perf record -D -1 --control fifo`, gdb Python breakpoints write enable/disable). gdb also logs start and end of each `runPass`/`runAnalysis` with its key (read from rdx at the exact entry, the Codon library has no debug information). Frame-pointer stacks, 4 kHz. DWARF stacks did not work: no frame inside the systest binary was resolved and most samples were empty. `scoped_compare.py` assigns each sample to the innermost pass by time and compares two windows (`scoped_small_vs_title.txt`, window 2 = small, window 4 = title; log `scoped_scope.log`). gdb and perf make the passes slower, so only the relative numbers count.
- `E191/phase_table.py`, `E191/phase_chart.py`: per-UDF phase table and chart from the 10 membind runs of E191 (`phase_table_membind.txt`, `phases_membind.png`).

**Result.**
1. Pass timers (3 processes, same in each): the pass-manager run of small takes 134-146 ms, of title 147-149 ms. The rest of the "Codon IR passes" phase (about 30 ms) is outside the pass manager and the same for both. The extra 12 ms: folding pass group +6 ms, capture analysis +3, side-effect +1, CFG +1.
2. Scoped profile, title against small: 967 against 879 samples. Per pass: folding group +49 (259 → 308), capture +10, side-effect +17, CFG +5, reaching definitions +3. Per function: `RDInspector::analyze` 9 → 27, the capture dataflow +13, malloc/free +30 (dataflow sets), `getReachingDefinitions` 2 → 8.
3. Both UDFs run the folding group with the same 3 rounds (3 side-effect, 3 capture and 6 reaching-definitions analyses each).
4. title.py is `("value " + str(x)).title()`: str.title loops over the characters. The dataflow analyses iterate over a loop until nothing changes, and constant propagation in the folding group asks the reaching definitions for each use. So the cost follows loops and definitions, not the number of IR nodes.
5. E191 membind table: all other changes have a measured cause. Remove unused follows the deleted functions (linked - used: 813 for numpy again, 1584 for title again, about 4-5 µs each). Open: restore of title +2 ms (base 1240 against 1198 IR types, not measured separately).

**Not done.** Iteration counts per function of the dataflow analyses (needs a probe in the Codon fork).
