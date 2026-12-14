#!/bin/bash
# E189: JIT compile time and time to full speed of Babelfish (Truffle/Graal) and PyPy, default and with an early forced
# compile, on the synthetic cases of E184 (Babelfish sample, 78) and the 25 UDFBench UDFs. One process at a time,
# CPUs 8-15, each part after the CPUs were quiet for 60 s. Usage: run_all.sh [PART...]  (default: all parts)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
BENCH=$HERE/../..
WORK=/tmp/E189-work
mkdir -p "$WORK" /tmp/E184-builtins
python3 -I "$BENCH/fuzz/gen_builtins.py" /tmp/E184-builtins > /dev/null
CASES=$(sed 's#^/tmp/E184-builtins#/tmp/E184-builtins#' "$HERE/../E184/babelfish.cases")
FORCED_CASES=$(awk 'NR % 3 == 1' "$HERE/../E184/babelfish.cases")
# Truffle: compile synchronously after a short profile (100 calls, 1000 loop iterations), one tier
TRUFFLE_FORCED="-Dpolyglot.engine.AllowExperimentalOptions=true -Dpolyglot.engine.BackgroundCompilation=false -Dpolyglot.engine.MultiTier=false -Dpolyglot.engine.SingleTierCompilationThreshold=100 -Dpolyglot.engine.OSRCompilationThreshold=1000"
# PyPy: trace at the first loop iteration and function call, bridges at the first guard failure
PYPY_FORCED="threshold=1,function_threshold=1,trace_eagerness=1"
JAVA=/home/lukas-ldap.linux/tools/graalvm/bin/java
PARTS=${*:-synthetic-babelfish synthetic-babelfish-forced synthetic-pypy synthetic-pypy-forced udfbench-babelfish udfbench-babelfish-forced udfbench-pypy udfbench-pypy-forced}
uptime >> "$HERE/uptime.txt"
for part in $PARTS; do
  python3 "$HERE/wait_quiet.py"
  echo "$part $(date -Is) $(uptime)" >> "$HERE/uptime.txt"
  case $part in
    synthetic-babelfish)
      taskset -c 8-15 python3 "$BENCH/fuzz/codon_diff.py" --compiler Babelfish --babelfish-timing 3 --babelfish-trace --jobs 1 \
        --work "$WORK" --results "$HERE/synthetic-babelfish.jsonl" $CASES > "$HERE/$part.log" 2>&1 ;;
    synthetic-babelfish-forced)
      opts=(); for o in $TRUFFLE_FORCED; do opts+=("--babelfish-java-opt=$o"); done
      taskset -c 8-15 python3 "$BENCH/fuzz/codon_diff.py" --compiler Babelfish --babelfish-timing 3 --babelfish-trace "${opts[@]}" \
        --jobs 1 --work "$WORK" --results "$HERE/synthetic-babelfish-forced.jsonl" $FORCED_CASES > "$HERE/$part.log" 2>&1 ;;
    synthetic-babelfish-forced-topup)
      # up to 4 cases per coverage set with the forced compile (added after the first run, for the coverage-set chart)
      opts=(); for o in $TRUFFLE_FORCED; do opts+=("--babelfish-java-opt=$o"); done
      taskset -c 8-15 python3 "$BENCH/fuzz/codon_diff.py" --compiler Babelfish --babelfish-timing 3 --babelfish-trace "${opts[@]}" \
        --jobs 1 --work "$WORK" --results "$HERE/synthetic-babelfish-forced-topup.jsonl" $(cat "$HERE/babelfish-forced-topup.cases") \
        > "$HERE/$part.log" 2>&1 ;;
    synthetic-babelfish-forced-topup2)
      # at least 3 cases per set of the correct-results chart (sets of 5 or more cases that Babelfish gets right)
      opts=(); for o in $TRUFFLE_FORCED; do opts+=("--babelfish-java-opt=$o"); done
      taskset -c 8-15 python3 "$BENCH/fuzz/codon_diff.py" --compiler Babelfish --babelfish-timing 3 --babelfish-trace "${opts[@]}" \
        --jobs 1 --work "$WORK" --results "$HERE/synthetic-babelfish-forced-topup2.jsonl" $(cat "$HERE/babelfish-forced-topup2.cases") \
        > "$HERE/$part.log" 2>&1 ;;
    synthetic-pypy)
      taskset -c 8-15 python3 "$BENCH/fuzz/pypy_jit_cases.py" --warmup 2 --work "$WORK" --results "$HERE/synthetic-pypy.jsonl" \
        $CASES > "$HERE/$part.log" 2>&1 ;;
    synthetic-pypy-forced)
      taskset -c 8-15 python3 "$BENCH/fuzz/pypy_jit_cases.py" --warmup 2 --jit "$PYPY_FORCED" --work "$WORK" \
        --results "$HERE/synthetic-pypy-forced.jsonl" $CASES > "$HERE/$part.log" 2>&1 ;;
    udfbench-babelfish)
      taskset -c 8-15 python3 "$BENCH/udfbench_babelfish/run.py" --experiment E189/udfbench-babelfish --babelfish /data-ssd/lukas/babelfish \
        --java $JAVA --scratch "$WORK/udfbench" --warmup-seconds 5 --trace > "$HERE/$part.log" 2>&1 ;;
    udfbench-babelfish-forced)
      opts=(); for o in $TRUFFLE_FORCED; do opts+=("--java-opt=$o"); done
      taskset -c 8-15 python3 "$BENCH/udfbench_babelfish/run.py" --experiment E189/udfbench-babelfish-forced \
        --babelfish /data-ssd/lukas/babelfish --java $JAVA --scratch "$WORK/udfbench" --warmup-seconds 5 --trace "${opts[@]}" \
        > "$HERE/$part.log" 2>&1 ;;
    udfbench-pypy|udfbench-pypy-forced)
      jit=(); [ $part = udfbench-pypy-forced ] && jit=(--jit "$PYPY_FORCED")
      (cd "$BENCH/udfbench_numba" && for udf in $(python3 -c "import udfs; print(' '.join(sorted(udfs.UDFS)))"); do
         taskset -c 8-15 /usr/bin/pypy3 "${jit[@]}" ../harness/pypy_jit_time.py udfbench "$udf" 5 || echo "{\"udf\": \"$udf\", \"error\": $?}"
       done) > "$HERE/$part.jsonl" 2> "$HERE/$part.log" ;;
  esac
done
uptime >> "$HERE/uptime.txt"
