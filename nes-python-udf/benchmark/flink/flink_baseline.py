"""PyFlink without a UDF: SELECT of the columns of a source of a NES benchmark test into a blackhole sink, on the tiny and x10 data,
best of --rounds, cost per row as in udfbench_flink.py. Flink's own cost per row (reading, sink), which the UDF queries contain as well.
Usage: /data-ssd/lukas/flink-baseline/venv/bin/python flink_baseline.py --test TEST --source NAME --columns id,amount,currency --out OUT"""
import argparse
import json
import os
import subprocess
import sys
import time

import udfbench_flink as bench

parser = argparse.ArgumentParser()
parser.add_argument("--test", required=True)
parser.add_argument("--source", required=True)
parser.add_argument("--columns", required=True)
parser.add_argument("--rounds", type=int, default=2)
parser.add_argument("--out", required=True)
arguments = parser.parse_args()
sources, _, _ = bench.parse_test(arguments.test)
columns = arguments.columns.split(",")


def run(file):
    environment = bench.make_environment("process")
    schema, _ = sources[arguments.source]
    bench.create_source(environment, arguments.source, schema, file, "src")
    kinds = dict(schema)
    environment.execute_sql("CREATE TEMPORARY TABLE sink (" + ", ".join(f"`{c}` {bench.TYPES[kinds[c]]}" for c in columns)
                            + ") WITH ('connector' = 'blackhole')")
    started = time.perf_counter()
    environment.execute_sql("INSERT INTO sink SELECT " + ", ".join(f"`{c}`" for c in columns) + " FROM src").wait()
    return time.perf_counter() - started


tiny_file, x10_file = sources[arguments.source][1], sources[arguments.source + "_x10"][1]
tiny = min(run(tiny_file) for _ in range(arguments.rounds))
x10 = min(run(x10_file) for _ in range(arguments.rounds))
record = {"source": arguments.source, "engine": "flink-baseline", "commit": subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True,
          text=True, cwd=bench.HERE).stdout.strip(), "cpus": sorted(os.sched_getaffinity(0)), "rounds": arguments.rounds, "tiny_s": tiny, "x10_s": x10,
          "rows_tiny": bench.rows(tiny_file), "rows_x10": bench.rows(x10_file)}
record["ns_per_row"] = (x10 - tiny) * 1e9 / (record["rows_x10"] - record["rows_tiny"])
open(arguments.out, "a").write(json.dumps(record) + "\n")
print(json.dumps(record))
