# Coalescer mutex, run SR2

- Binary: `//nes-systests/systest:systest`, release build, from commit 6985d21432 (PR 2151 head 423f75cfb8 plus benchmark files).
- Data: `large/nexmark/bid_653M.csv` (18.1M rows) from `/data-ssd/lukas/nes-large-data`.
- Profiles: `MergeUnderLock_profile.test` (25 % filter, delay 1 ms) and `MergeUnderLock_profile_off.test` (delay 0),
  compiled mode, `nautilus_perf=true`; 16 workers on NUMA nodes 0-1, 4 workers on node 0.
- `perf record --call-graph fp -e cycles/freq=999/ -e context-switches/period=1/`; evaluated with
  `perf script --addr2line ~/.cargo/bin/addr2line -F comm,event,ip,sym` and `attribute.awk`.
- Throughput: `run_throughput.sh` (3 filters, delay 0 and 1000 us, best of 3 rounds); `throughput-*.json`.

# Spin lock A/B, run SR3

- Binaries: std::mutex from 6985d21432, `folly::MicroSpinLock` from 56cc9f81fb; release builds.
- `run_lock_ab.sh <worktree> <out> 10 mutex=<binary> spin=<binary>`: 10 interleaved runs per variant,
  4 workers on node 0 and 16 workers on nodes 0-1, `perf stat -e cycles,context-switches` over the whole process; `lock-ab.csv`.
- Profile of the spin lock at 16 workers as in SR2: `attribution-t16-spin.txt`. Charts: `uv run plot_spin.py`.
