# Coalescer mutex, run SR2

- Binary: `//nes-systests/systest:systest`, release build, from commit 6985d21432 (PR 2151 head 423f75cfb8 plus benchmark files).
- Data: `large/nexmark/bid_653M.csv` (18.1M rows) from `/data-ssd/lukas/nes-large-data`.
- Profiles: `MergeUnderLock_profile.test` (25 % filter, delay 1 ms) and `MergeUnderLock_profile_off.test` (delay 0),
  compiled mode, `nautilus_perf=true`; 16 workers on NUMA nodes 0-1, 4 workers on node 0.
- `perf record --call-graph fp -e cycles/freq=999/ -e context-switches/period=1/`; evaluated with
  `perf script --addr2line ~/.cargo/bin/addr2line -F comm,event,ip,sym` and `attribute.awk`.
- Throughput: `run_throughput.sh` (3 filters, delay 0 and 1000 us, best of 3 rounds); `throughput-*.json`.
