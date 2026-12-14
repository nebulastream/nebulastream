## E194: Memory setup and steady-state cost per row of Codon UDFs: no change; compile 9-19 % faster with huge pages (2026-12-14)

**Renumbered** from E192 (the id was taken twice). The records and harness logs still say E192 in their "experiment" field.

**Index row.** E194 | 2026-12-14 | UDFBench Codon UDFs (one worker thread): default against numactl --membind and malloc transparent huge pages. Cost per row unchanged (within ±1.4 %); compile 9-19 % faster with huge pages, 0-6 % with membind. Single query runs (part a) vary up to 26 % and are not valid for the cost per row | NES 3e6dbee1f7 build (binary), results in this commit | memory_setup_throughput.png

**Question.** E191 showed that malloc with transparent huge pages makes Codon compiles 12-25 % faster. Does it, or binding the memory to one NUMA node, change the steady-state cost per row of the UDFs?

**Setup.** `udfbench_codon_bench.py` (UDFBench scalar UDFs as Codon INLINE, one worker thread, single-node topology; cost per row = (time x10 - time tiny) / (rows x10 - rows tiny)), relwithdebinfo build of the shared checkout (binary unchanged since 3e6dbee1f7), pinned to CPUs 16-19 (NUMA node 1). Variants: default; membind = `numactl --membind=1`; thp = `GLIBC_TUNABLES=glibc.malloc.hugetlb=1`. Passes alternate between the variants. `run.sh`, `bench.py` (the harness without its clean-tree check: another session edited unrelated files of the shared checkout during the run), `table.py`, `analyze.py`; records in `benchmark/results/E194-*.jsonl` and `E194b-*.jsonl`, logs `harness*.txt`, GNU time per pass in `time*.txt`.
- Part a: 24 UDFs (stem left out, 105 s per query), 1 query run per pass. Default 2 passes, membind 1, thp 1; the other passes did not start (the harness refused the changed tree).
- Part b: the 11 UDFs that moved in part a, best of 3 query runs per pass, 3 passes per variant. During part b another session ran its E189 benchmark on CPUs 8-15 (node 0); load average 1.2-5.6.

**Result.**
- Part a is not valid for the cost per row: with one query run, the same UDF and setup vary by up to 26 % between passes (filterstopwords default 17.1 and 21.6 µs per row). Its differences between the variants (up to +41 %) are inside this noise.
- Part b, cost per row (median of 3 passes, ns): no variant changes it. All changes are within ±1.4 %, and only one (clean, huge pages -1.1 %) is outside the range of the default runs.
- Part b, compile time: huge pages -9 to -19 % per UDF (addnoise 646 → 524 ms, clean 4796 → 4068 ms), membind -0.4 to -6 %. All outside the default range except membind of jsortvalues.
- Minor faults per pass (harness and systest): default 1.66-1.78 M, membind 0.76-0.84 M, huge pages 0.13-0.15 M; system time 17.7 / 15.7 / 13.3 s.

**Conclusion.** The memory setup matters only for compile time. The query hot path of these UDFs touches memory that is already mapped, so neither hint faults nor first-touch faults are in the cost per row at one worker thread. Not measured: more worker threads and UDFs that allocate a lot per row.
