## E198: Codon fork fix lets NES hide the base's inline-LLVM functions too (2026-12-14)

**Question.** After E197, small again still spent 34 ms in LLVM IR: Codon emitted the base's 398 inline-LLVM functions for each UDF, because emitting one lazily inside another body broke generators. Does a Codon fix remove this cost?

**Setup.**
- Codon fork commit 8cfb1f0a (ls-1801/codon, branch nebulastream, pushed): `makeLLVMFunction` saves and restores the coroutine state and the builder's debug location around the emission of an LLVM function. Built in /data-ssd/lukas/codon-e197 (own clone, own build dir, same compiler, flags and LLVM as the vcpkg port), libcodonc.a copied into this worktree's build (`vcpkg_installed/.../libcodonc.a`; the port's library kept as `libcodonc.a.port-573b23c`). Port updated to 8cfb1f0a (port-version 50) in f73b9e5e30; a vcpkg build of the port was not run.
- NES f73b9e5e30: the base's inline-LLVM functions are hidden too. `NES_CODON_SHOW_LLVM_FUNCS=1` keeps them visible (= E197 final), `NES_CODON_EMIT_ALL=1` = old behavior.
- `run.sh`: 7-UDF order, three variants taking turns (off, visible, on), 10 rounds, compile cache off, `numactl --membind=1`, CPUs 16-19, load average about 1 before the run (`uptime_before_ab.txt`). `table.py runs.jsonl off on` → `table.txt`; `table.py runs.jsonl visible on` → `table_visible_vs_on.txt` (the column labels say off/on: read them as the two variants given). `chart.py` → `emit_filter.png` (off against on).
- `probe.sh`: functions Codon emits per cell. `systests.sh`: UDF systests, interpreter mode, on and off.

**Result.**
1. Probe: per cell after numpy, Codon emits 6-30 base functions (only the inline-LLVM functions the UDF uses), instead of 398 (E197) or 1082 (before E197).
2. CodonModuleInitError.test (aborted in the first E197 version) passes. UDF systests: 417 passed, 10 failed, 4 skipped, the same 10 setup failures (pandas, venv, IREE) with and without the filter; function/PythonUDF*.test pass.
3. Medians of 10 (ms), off → on: small 1511 → 1490 (=), title 794 → 785 (=), re 2086 → 2063 (=), numpy 6617 → 6580 (=), **numpy again 1180 → 867, title again 665 → 545, small again 382 → 268**. LLVM IR of small again 90.5 → 4.6 ms; of the first four UDFs 9-13 ms less each.
4. Against the E197 filter (visible → on): numpy again 899 → 867, title again 581 → 545, small again 303 → 268; LLVM IR of small again 33.7 → 4.6 ms. Same as the invalid first E197 version (267 ms).

**Open.** Query throughput with the filter not measured. The probe switches (`NES_CODON_REEMIT_PROBE`, `NES_CODON_EMIT_ALL`, `NES_CODON_SHOW_LLVM_FUNCS`) must be removed before a merge. Link base still grows with the base (78 ms at 1.17 MB; the filter also makes the base smaller: 1.32 MB before).

**Phase chart and table with the filter** (03061055bf): `phase_chart.py` → `phases_on.png`, `phase_table.py on` → `phase_table_on.txt`, from the 10 runs of variant on. Used in the compile-time doc in place of the E191 chart.
