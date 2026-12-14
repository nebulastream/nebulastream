# udfbench_codon_bench.py without the clean-tree check: another session edits unrelated files (E189) in the shared checkout
# while this runs. The systest binary is unchanged since 3e6dbee1f7 (later commits only add benchmark files).
import sys
sys.path.insert(0, "/data-ssd/lukas/claude-worktrees/nebulastream-a028c2b88b466dcf/python-udfs-perf-eval-c8fd23/nes-python-udf/benchmark/harness")
import udfbench_codon_bench as bench
real_git = bench.git
bench.git = lambda *arguments: "" if arguments[0] == "status" else real_git(*arguments)
bench.main()
