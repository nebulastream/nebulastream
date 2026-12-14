## E191: Page faults of the Codon compiles are NUMA balancing and first touch; huge pages make compiles 12-25 % faster (2026-12-14)

**Index row.** E191 | 2026-12-14 | Cause of the page faults in the Codon compiles: 46 % are NUMA balancing hint faults (memory bound to one node removes them: up to 174 ms per UDF), 54 % are first touch (= peak RSS 2.27 GB / 4 KiB); malloc with transparent huge pages removes 98 % of the faults: compiles 12-25 % faster. Corrects E190 (restore "position effect", "heap growth" event) | NES 80d02e4226 (no code change), results in this commit | memory_setup.png

**Question.** E190 explained the slow restore of the second UDF and a 15-20 ms event in about half the runs with minor page faults. The machine has 8 NUMA nodes of 127 GB each (99 GB free on node 0 at the time of the run), so memory shortage cannot be the cause. Where do the page faults come from, and what do they cost?

**Setup.** NES 80d02e4226 (normal code, E190 probes removed), relwithdebinfo, systest, compile cache off, `chart_order.test` of E190, pinned to CPUs 16-19 (NUMA node 1), machine idle (load < 0.5). `run.sh`: one systest process per run; per run the minor faults and max RSS of the process (GNU time), system time, the system-wide `numa_hint_faults` delta of /proc/vmstat, and the compile statistics. Records in `runs.jsonl`, log `run.log`, `table.py` (base against membind per phase), `analyze.py` (summary.json, memory_setup.png). Variants:
- base: default (kernel.numa_balancing=1, THP madvise): 10 runs.
- membind: `numactl --membind=1`. NUMA balancing does not scan memory with a strict bind policy, so no hint faults: 10 runs.
- notrim: `GLIBC_TUNABLES=glibc.malloc.trim_threshold=16G:glibc.malloc.mmap_threshold=32M`, glibc keeps freed memory: 3 runs. both = membind + notrim: 3 runs.
- thp: `GLIBC_TUNABLES=glibc.malloc.hugetlb=1`, malloc asks for transparent huge pages (madvise): 3 runs. membind_thp: 3 runs.
- Call stacks: `perf record -e page-faults -c 1 -g` of one base run (not kept, 380 MB): 99.6 % of the faults are in the compile thread; 29 % in `_int_malloc`, 13 % memset, 11 % `deleteCodonCompiler`, 9 % `_int_free_merge_chunk`, 7 % AST destructors. Faults in destructors and in `free` touch memory that is already resident: these are hint faults.

**Result** (medians).

| Variant | Minor faults per process | NUMA hint faults | Max RSS | System time |
|---|---|---|---|---|
| base | 1 044 000 | 482 000 | 2.27 GB | 3.1 s |
| membind | 562 000 | 0-15 000 | 2.27 GB | 2.2 s |
| notrim | 1 096 000 | 552 000 | 2.27 GB | 3.2 s |
| thp | 16 000 | 1 700 | 2.29 GB | 0.36 s |

| Compile time (ms) | small | title | re | numpy | numpy again | title again | small again |
|---|---|---|---|---|---|---|---|
| base | 1580 | 817 | 2206 | 6778 | 1190 | 706 | 382 |
| membind | 1504 | 795 | 2088 | 6548 | 1182 | 665 | 381 |
| thp | 1247 | 732 | 1909 | 5064 | 1075 | 596 | 336 |

1. **Two kinds of minor faults, neither from memory shortage.**
   - First touch: Linux gives a physical page to a process only when the process first writes it. 562 000 faults x 4 KiB = 2.30 GB = the max RSS. So each page faults once, and freed memory is not given back and touched again (notrim changes nothing).
   - NUMA hint faults: with kernel.numa_balancing=1 the kernel marks a part of the address space inaccessible again and again (time-driven scan), so that the next access faults and the kernel learns which node uses the page. These faults hit memory that is already resident. 482 000 per process, 46 % of all faults.
2. **The hint faults are the "page-fault event" and the "position effect" of E190.** Without them (membind), the restore of re goes from 100 to 32 ms, of numpy from 160 to 100 ms, of title again from 79 to 56 ms; extend base of small from 177 to 106 ms; the link base spread of title again (84-104 ms) goes away. Which phase pays depends on where the scan is in time, so a change of the code before (like the E190 probes) moves the cost to other phases. The E190 statements "slow restore of the second UDF is a position effect" and "one-off page faults from heap growth" are wrong: both are hint faults. Restore without hint faults follows the size of the type checker cache (23-32 ms with the stdlib, 100 ms after numpy, 56 ms with numpy in the base).
3. **Huge pages remove the first-touch cost too.** With `glibc.malloc.hugetlb=1` one fault maps 2 MB: 16 000 faults, system time 0.36 s, the same RSS. Every compile is faster: 12 % (title, numpy again, small again) to 25 % (numpy). Part of the gain is fewer TLB misses in the pointer-heavy type checker; this run does not separate the two. With huge pages, membind gives nothing more (hint faults also drop to 1 700, one per 2 MB).

**Not done.** NES sets no THP or NUMA policy today. Possible change: set the tunable (or `madvise(MADV_HUGEPAGE)` on the heap) for the worker process; check the effect on steady-state query throughput first. Only compile time is measured here.
