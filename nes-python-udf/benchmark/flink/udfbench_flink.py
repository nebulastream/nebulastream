"""UDFBench scalar UDFs in PyFlink: the queries of nes-systests/benchmark/UdfBenchCodonNumba.test (the NES side of the comparison,
run by harness/udfbench_codon_bench.py), with the unchanged UDFBench files (flink_udfs.py), on the same tiny and x10 data.

For each query: one Flink job on the tiny data and one on the x10 data, into a blackhole sink, each in a new table environment
(streaming mode, parallelism 1, as the one worker thread of the NES side), best of --rounds. The cost per row is
(time x10 - time tiny) / (rows x10 - rows tiny), as on the NES side, which leaves out fixed costs such as the job start.
--mode selects PyFlink's Python execution: process (a separate Python worker, Beam; like NES OUT_OF_PROCESS) or thread
(CPython embedded in the TaskManager JVM, PEMJA; like NES IN_PROCESS). --check compares the results on the tiny data with
a direct call of each UDF on the same rows instead of measuring.

Run with the PyFlink venv (Python 3.12, apache-flink 2.3.0):
  /data-ssd/lukas/flink-baseline/venv/bin/python udfbench_flink.py --mode process --out results.jsonl [--udfs clean,jaccard] [--rounds 3]
"""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPOSITORY = os.path.abspath(os.path.join(HERE, "../../.."))
TEST = os.path.join(REPOSITORY, "nes-systests/benchmark/UdfBenchCodonNumba.test")
UDF_DIRECTORY = os.path.join(REPOSITORY, "nes-systests/udf/pyudfs")
DATA = "/dev/shm/streamudfbench-data"
TYPES = {"VARSIZED": "STRING", "INT32": "INT", "INT64": "BIGINT", "UINT64": "BIGINT", "FLOAT64": "DOUBLE", "BOOLEAN": "BOOLEAN"}


def parse_test(path):
    """Sources (name -> (columns, file)), functions (name -> (UDFBench name, argument types, result type)) and the queries on the
    tiny data (function, source, arguments, where), from the NES benchmark test."""
    text = open(path).read()
    sources = {}
    for name, columns, file in re.findall(r"CREATE LOGICAL SOURCE (\w+)\((.*?)\);\n.*?\nATTACH FILE (\S+)", text, flags=re.S):
        parsed = [(c.split()[0], c.split()[1]) for c in re.sub(r"\s+", " ", columns).split(",")]
        sources[name] = (parsed, os.path.join(DATA, file))
    functions = {}
    for name, arguments, result, entry in re.findall(r"CREATE FUNCTION (\w+) \((.*?)\) RETURNS (\w+) .*?ENTRYPOINT '[\w.]+\.(\w+)'", text):
        functions[name] = (entry, [a.split()[1] for a in arguments.split(",")], result)
    queries = []
    for statement in re.findall(r"^SELECT (.*?) INTO Void\(\);", text, flags=re.M):
        source = re.search(r"FROM (\w+)", statement).group(1)
        if source.endswith("_x10"):
            continue
        call = re.search(r"(\w+)\((.*?)\)(?: AS r| >)", statement)
        if call is None:  # a query without a UDF, e.g. of a baseline test
            continue
        queries.append({"function": call.group(1), "source": source, "arguments": call.group(2), "select": statement})
    return sources, functions, queries


def flink_literal(argument):
    """A NES literal or column of a UDF call as Flink SQL."""
    match = re.fullmatch(r"(INT64|FLOAT64|INT32)\((.*)\)", argument.strip())
    if match:
        return f"CAST({match.group(2)} AS {TYPES[match.group(1)]})"
    return argument.strip()


def split_arguments(arguments):
    return [a for a in re.findall(r"'[^']*'|[^,]+", arguments) if a.strip()]


def make_environment(mode):
    from pyflink.table import EnvironmentSettings, TableEnvironment
    environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = environment.get_config()
    config.set("parallelism.default", "1")
    config.set("python.execution-mode", mode)
    config.set("python.executable", sys.executable)
    config.set("python.client.executable", sys.executable)
    environment.add_python_file(os.path.join(HERE, "flink_udfs.py"))
    environment.add_python_file(UDF_DIRECTORY)
    return environment


def create_source(environment, name, columns, file, table):
    schema = ", ".join(f"`{column}` {TYPES[kind]}" for column, kind in columns)
    environment.execute_sql(
        f"CREATE TEMPORARY TABLE `{table}` ({schema}) WITH ('connector' = 'filesystem', 'path' = '{file}', 'format' = 'csv', "
        f"'csv.field-delimiter' = '\\t', 'csv.disable-quote-character' = 'true', 'csv.null-literal' = '')")


def register(environment, function, functions, pandas=False):
    from pyflink.table import DataTypes
    from pyflink.table.udf import udf
    import flink_udfs
    entry, arguments, result = functions[function]
    kinds = {"STRING": DataTypes.STRING(), "BIGINT": DataTypes.BIGINT(), "DOUBLE": DataTypes.DOUBLE(), "INT": DataTypes.INT(),
             "BOOLEAN": DataTypes.BOOLEAN()}
    if pandas:
        environment.create_temporary_function(function, udf(flink_udfs.UdfBenchPandasFunction(entry), input_types=[kinds[TYPES[a]] for a in arguments],
                                                            result_type=kinds[TYPES[result]], func_type="pandas"))
        return
    environment.create_temporary_function(function, udf(flink_udfs.UdfBenchFunction(entry), input_types=[kinds[TYPES[a]] for a in arguments],
                                                        result_type=kinds[TYPES[result]]))


def flink_select(query, table, columns):
    """The NES query as Flink SQL: the source renamed, NES literals as casts, and column names quoted (date is a keyword in Flink)."""
    select = query["select"].replace(f"FROM {query['source']}", f"FROM `{table}`")
    select = re.sub(r"\b(INT64|FLOAT64|INT32)\(([^()]*)\)", lambda m: f"CAST({m.group(2)} AS {TYPES[m.group(1)]})", select)
    names = {column for column, _ in columns}
    parts = re.split(r"('[^']*')", select)
    return "".join(part if part.startswith("'") else re.sub(r"\b(\w+)\b", lambda m: f"`{m.group(1)}`" if m.group(1) in names else m.group(1), part)
                   for part in parts)


def run_query(mode, query, sources, functions, dataset, pandas=False):
    columns, file = sources[query["source"]]
    if dataset == "x10":
        file = sources[query["source"] + "_x10"][1]
    environment = make_environment(mode)
    create_source(environment, query["source"], columns, file, "src")
    register(environment, query["function"], functions, pandas)
    select = flink_select(query, "src", columns)
    output = "id STRING" if "AS r" not in select else "id STRING, r " + TYPES[functions[query["function"]][2]]
    environment.execute_sql(f"CREATE TEMPORARY TABLE sink ({output}) WITH ('connector' = 'blackhole')")
    started = time.perf_counter()
    environment.execute_sql(f"INSERT INTO sink SELECT {select}").wait()
    return time.perf_counter() - started


def rows(file):
    with open(file, "rb") as handle:
        return sum(1 for _ in handle)


def check(query, sources, functions):
    """Compares Flink's results on the tiny data with a direct call of the UDF on the rows that Python's csv module reads."""
    sys.path.insert(0, UDF_DIRECTORY)
    import StreamUDFBench.udfbench_scalar as scalar
    columns, file = sources[query["source"]]
    environment = make_environment("process")
    create_source(environment, query["source"], columns, file, "src")
    register(environment, query["function"], functions)
    flink = [tuple(row) for row in environment.execute_sql(f"SELECT {flink_select(query, 'src', columns)}").collect()]
    names = [c for c, _ in columns]
    entry, kinds, _ = functions[query["function"]]
    convert = {"VARSIZED": str, "FLOAT64": float, "INT64": int, "INT32": int}
    expected = []
    with open(file, newline="") as handle:
        for record in csv.reader(handle, delimiter="\t", quoting=csv.QUOTE_NONE):
            row = dict(zip(names, record))
            arguments = []
            for argument, kind in zip(split_arguments(query["arguments"]), kinds):
                literal = flink_literal(argument)
                if argument.strip() in row:
                    arguments.append(convert[kind](row[argument.strip()]) if row[argument.strip()] != "" else None)
                elif argument.strip().startswith("'"):
                    arguments.append(argument.strip()[1:-1])
                else:
                    arguments.append(convert[kind](re.search(r"CAST\((.*) AS", literal).group(1)))
            value = getattr(scalar, entry)(*arguments)
            expected.append((row["id"], value))
    if "AS r" not in query["select"]:
        return {"rows_flink": len(flink), "rows_python": len(expected), "equal": None}
    differing = sum(1 for a, b in zip(flink, expected) if a != b and not (isinstance(a[1], float) and isinstance(b[1], float) and abs(a[1] - b[1]) < 1e-9))
    return {"rows_flink": len(flink), "rows_python": len(expected), "differing": differing + abs(len(flink) - len(expected)),
            "first_difference": next(([list(a), list(b)] for a, b in zip(flink, expected) if a != b), None)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["process", "thread"], default="process")
    parser.add_argument("--out", required=True)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--udfs", help="comma-separated UDFBench names, e.g. clean,jaccard; default: all")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--test", default=TEST, help="the NES benchmark test whose sources and queries to run (default: UdfBenchCodonNumba.test)")
    parser.add_argument("--pandas", action="store_true",
                        help="Pandas UDFs with the vectorized versions (StreamUDFBench/udfbench_pandas.py); with --udfs of these")
    arguments = parser.parse_args()
    if arguments.pandas and arguments.mode == "thread":
        # PyFlink 2.3 runs Pandas UDFs in a Beam worker process also in thread mode, without a message (E179/E180 checked with
        # /proc/self/exe in the UDF), so such a run would measure process mode.
        parser.error("Pandas UDFs do not run in thread mode: PyFlink falls back to process mode; use --mode process")
    # In thread mode, the CPython that PEMJA embeds in the TaskManager JVM does not see the venv: without PYTHONPATH it finds
    # neither pemja nor pyflink. The JVM, which PyFlink starts below, inherits the variable.
    import site
    os.environ["PYTHONPATH"] = os.pathsep.join([*site.getsitepackages(), HERE, UDF_DIRECTORY, os.environ.get("PYTHONPATH", "")]).rstrip(os.pathsep)
    sys.path.insert(0, HERE)
    sources, functions, queries = parse_test(arguments.test)
    wanted = set(arguments.udfs.split(",")) if arguments.udfs else None
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=HERE).stdout.strip()
    import pyflink.version
    with open(arguments.out, "a") as sink:
        for query in queries:
            name = functions[query["function"]][0]
            if wanted and name not in wanted:
                continue
            record = {"udf": name, "engine": "flink-pandas" if arguments.pandas else "flink", "mode": arguments.mode, "commit": commit, "pyflink": pyflink.version.__version__,
                      "python": sys.version.split()[0], "source": query["source"], "rounds": arguments.rounds,
                      "cpus": sorted(os.sched_getaffinity(0))}
            if arguments.check:
                record.update(check=check(query, sources, functions))
            else:
                tiny = min(run_query(arguments.mode, query, sources, functions, "tiny", arguments.pandas) for _ in range(arguments.rounds))
                x10 = min(run_query(arguments.mode, query, sources, functions, "x10", arguments.pandas) for _ in range(arguments.rounds))
                rows_tiny = rows(sources[query["source"]][1])
                rows_x10 = rows(sources[query["source"] + "_x10"][1])
                record.update(tiny_s=tiny, x10_s=x10, rows_tiny=rows_tiny, rows_x10=rows_x10,
                              ns_per_row=(x10 - tiny) * 1e9 / (rows_x10 - rows_tiny))
            sink.write(json.dumps(record) + "\n")
            sink.flush()
            print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
