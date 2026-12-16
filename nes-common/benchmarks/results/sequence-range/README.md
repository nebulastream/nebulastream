# Sequence range benchmark, run 1

- Commit: e7c376bf4f (PR 2151 head 423f75cfb8 plus the benchmark)
- Binary: `//nes-common/benchmarks:sequence-range-benchmark`, release build (`-O2 -DNO_ASSERT`, no `-march=native`)
- Command: `numactl --cpunodebind=0 --membind=0 ./sequence-range-benchmark 2097152`
- Machine: fat1-vm, AMD EPYC 7742, 8 NUMA nodes; one origin, ranges inserted in order, 1 and 4 threads, 5 repetitions
- Charts: `uv run plot.py e7c376bf4f-release-n2M-node0.csv seqrange`
