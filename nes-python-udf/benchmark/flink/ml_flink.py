"""The ML suite (../ml/cases) in PyFlink: the counterpart of ../ml/e2e_bench.py, port level.

Per case and shape, Flink jobs on a small and a large source (the case inputs repeated), parallelism 1, blackhole sink, each
in a new table environment, best of --rounds. Time per row = (large - small) / (rows large - rows small), as e2e_bench.py,
so job start, imports and the model compile are not in it. Shapes:
- pre:  SELECT pre(input) FROM source
- post: SELECT post(model output) FROM source
- e2e:  one UDF with pre, the model and post (ml_flink_udf.py). Flink has no MODEL_INFERENCE; the UDF runs the model with
        OpenVINO 2025.3 and the hints of NES, so the model costs the same as in NES.
Text arguments are base64 in the CSV and go through Flink's FROM_BASE64, as in NES. Arguments of kind BYTES (post inputs)
are decoded in the UDF, because Flink's FROM_BASE64 returns a STRING. Pixels and audio samples stay base64 text, which the
pre UDF decodes itself, as in NES. --check compares the Flink results on the small source with direct calls instead.

Run with the venv of PyFlink and OpenVINO, after `source ../ml/env.sh` (ML_MODELS):
  /data-ssd/lukas/flink-ml/venv/bin/python ml_flink.py --mode thread --out OUT.jsonl ../ml/cases/text_sst2 ...
"""
import argparse
import base64
import json
import os
import shutil
import site
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ML = os.path.join(HERE, "..", "ml")
sys.path.insert(0, os.path.join(HERE, "..", "fuzz"))
sys.path.insert(0, HERE)
import codon_diff  # noqa: E402

FLINK_TYPES = {"INT64": "BIGINT", "VARSIZED": "STRING", "BYTES": "STRING"}


def load_case(directory, scratch, shape):
    name = os.path.basename(os.path.normpath(directory))
    modules = os.path.join(scratch, name, "modules")
    os.makedirs(modules, exist_ok=True)
    headers = {}
    for stage in ("pre", "post"):
        headers[stage] = codon_diff.parse_case(os.path.join(directory, f"port_{stage}.py"))
        shutil.copy(os.path.join(directory, f"port_{stage}.py"), os.path.join(modules, f"{name}_port_{stage}.py"))
    spec_path = os.path.join(directory, "model.json")
    spec = json.load(open(spec_path)) if os.path.exists(spec_path) else None
    model = os.path.join(os.environ["ML_MODELS"], name, spec["model"] if spec and "model" in spec else "model.onnx")
    import_paths = [modules] + [p for stage in ("pre", "post") for p in headers[stage]["import_paths"]]
    pre_args, post_args = headers["pre"]["args"], headers["post"]["args"]
    stage = "post" if shape == "post" else "pre"
    return {"name": name, "shape": shape, "args": post_args if shape == "post" else pre_args, "import_paths": import_paths,
            "pre_module": f"{name}_port_pre", "post_module": f"{name}_port_post", "pre_entry": headers["pre"]["entry"],
            "post_entry": headers["post"]["entry"], "model": model, "spec": spec, "post_extra": len(post_args) - 1,
            "rows": headers[stage]["inputs"]}


def raw_base64(case, index):
    """Pixels and audio samples (the last VARSIZED argument of a vision or audio pre) are base64 text the UDF decodes itself."""
    return (case["shape"] != "post" and case["args"][index] == "VARSIZED" and case["name"].startswith(("vision_", "audio_"))
            and index == len(case["args"]) - 1)


def csv_value(case, index, value):
    kind = case["args"][index]
    if kind == "INT64" or raw_base64(case, index):
        return str(value)
    if kind == "BYTES":
        return value["b64"]
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


def direct_row(case, row):
    """A row as the UDF gets it from Flink: text decoded (FROM_BASE64), BYTES still base64."""
    return [value["b64"] if kind == "BYTES" else value for kind, value in zip(case["args"], row)]


def make_function(case):
    import ml_flink_udf
    return ml_flink_udf.MlFunction(case)


def usable_rows(case):
    """The rows on which the UDF does not raise: an exception fails the job (the audio inputs have a wrong row on purpose)."""
    function = make_function(case)
    function.open(None)
    kept, results, started = [], [], time.perf_counter()
    for row in case["rows"]:
        try:
            results.append(function.eval(*direct_row(case, row)))
            kept.append(row)
        except Exception:
            pass
    seconds = (time.perf_counter() - started) / max(1, len(case["rows"]))
    return kept, results, seconds


def write_source(case, rows, count, path):
    lines = [",".join(csv_value(case, i, v) for i, v in enumerate(row)) for row in rows]
    with open(path, "w") as file:
        for index in range(count):
            file.write(lines[index % len(lines)] + "\n")


def make_environment(mode):
    from pyflink.table import EnvironmentSettings, TableEnvironment
    environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    config = environment.get_config()
    config.set("parallelism.default", "1")
    config.set("python.execution-mode", mode)
    config.set("python.executable", sys.executable)
    config.set("python.client.executable", sys.executable)
    environment.add_python_file(os.path.join(HERE, "ml_flink_udf.py"))
    return environment


def prepare_job(mode, case, path):
    from pyflink.table import DataTypes
    from pyflink.table.udf import udf
    environment = make_environment(mode)
    fields = [f"a{i}" for i in range(len(case["args"]))]
    schema = ", ".join(f"{f} {FLINK_TYPES[k]}" for f, k in zip(fields, case["args"]))
    environment.execute_sql(f"CREATE TEMPORARY TABLE src ({schema}) WITH ('connector' = 'filesystem', 'path' = '{path}', "
                            "'format' = 'csv', 'csv.disable-quote-character' = 'true')")
    kinds = {"BIGINT": DataTypes.BIGINT(), "STRING": DataTypes.STRING()}
    result = DataTypes.BYTES() if case["shape"] == "pre" else DataTypes.STRING()
    environment.create_temporary_function("ml", udf(make_function(case), input_types=[kinds[FLINK_TYPES[k]] for k in case["args"]],
                                                    result_type=result))
    arguments = ", ".join(f if case["args"][i] in ("INT64", "BYTES") or raw_base64(case, i) else f"FROM_BASE64({f})"
                          for i, f in enumerate(fields))
    return environment, f"SELECT ml({arguments}) AS r FROM src", "BYTES" if case["shape"] == "pre" else "STRING"


def run_job(mode, case, path):
    environment, select, kind = prepare_job(mode, case, path)
    environment.execute_sql(f"CREATE TEMPORARY TABLE sink (r {kind}) WITH ('connector' = 'blackhole')")
    started = time.perf_counter()
    environment.execute_sql(f"INSERT INTO sink {select}").wait()
    return time.perf_counter() - started


def check(mode, case, rows, expected, path):
    environment, select, _ = prepare_job(mode, case, path)
    flink = [row[0] for row in environment.execute_sql(select).collect()][:len(rows)]
    differing = [i for i, (a, b) in enumerate(zip(flink, expected)) if a != b]
    return {"rows": len(rows), "rows_flink": len(flink), "differing": len(differing) + abs(len(flink) - len(expected)),
            "first_difference": [str(flink[differing[0]])[:200], str(expected[differing[0]])[:200]] if differing else None,
            "first_result": str(flink[0])[:200] if flink else None}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["process", "thread"], default="process")
    parser.add_argument("--out", required=True)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--shapes", default="pre,post,e2e")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--seconds", type=float, default=3.0, help="target time of the large source (as e2e_bench.py)")
    parser.add_argument("--max-bytes", type=float, default=300e6)
    parser.add_argument("--scratch", default="/dev/shm/flink-ml")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--profile", action="store_true", help="e2e: time pre, model and post inside the UDF (stage_ms_per_row)")
    parser.add_argument("cases", nargs="+")
    arguments = parser.parse_args()
    # Thread mode: the CPython that PEMJA embeds in the TaskManager JVM sees the venv only through PYTHONPATH (see udfbench_flink.py).
    os.environ["PYTHONPATH"] = os.pathsep.join([*site.getsitepackages(), HERE, os.environ.get("PYTHONPATH", "")]).rstrip(os.pathsep)
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=HERE).stdout.strip()
    import openvino
    import pyflink.version
    for directory in arguments.cases:
        for shape in arguments.shapes.split(","):
            case = load_case(directory, arguments.scratch, shape)
            rows, expected, direct_s = usable_rows(case)
            line_bytes = sum(len(",".join(csv_value(case, i, v) for i, v in enumerate(r))) + 1 for r in rows) / len(rows)
            large = max(16, min(int(arguments.seconds / max(direct_s, 2e-6)), int(arguments.max_bytes / line_bytes)))
            # whole multiples of the input rows, so that the rows of large - small are the inputs in equal parts (their costs differ)
            n = len(rows)
            large = max(4 * n, -(-large // n) * n)
            small = max(n, large // 4 // n * n)
            data = os.path.join(arguments.scratch, case["name"], shape)
            os.makedirs(data, exist_ok=True)
            record = {"experiment": arguments.experiment, "case": case["name"], "shape": shape, "level": "port", "mode": arguments.mode,
                      "commit": commit, "pyflink": pyflink.version.__version__, "openvino": openvino.__version__,
                      "python": sys.version.split()[0], "rounds": arguments.rounds, "cpus": sorted(os.sched_getaffinity(0)),
                      "rows_input": len(rows), "direct_ms_per_row": direct_s * 1e3}
            if arguments.check:
                path = os.path.join(data, "check.csv")
                write_source(case, rows, len(rows), path)
                record.update(check=check(arguments.mode, case, rows, expected, path))
            else:
                times, profiles = {}, {}
                for size, count in (("small", small), ("large", large)):
                    path = os.path.join(data, f"{size}.csv")
                    write_source(case, rows, count, path)
                    for round_index in range(arguments.rounds):
                        if arguments.profile and shape == "e2e":
                            case["profile_path"] = os.path.join(data, f"profile_{size}_{round_index}.json")
                        seconds = run_job(arguments.mode, case, path)
                        if size not in times or seconds < times[size]:
                            times[size] = seconds
                            if case.get("profile_path"):
                                profiles[size] = json.load(open(case["profile_path"]))
                    os.remove(path)
                record.update(rows_small=small, rows_large=large, small_s=times["small"], large_s=times["large"],
                              ms_per_row=(times["large"] - times["small"]) * 1e3 / (large - small))
                if profiles:
                    # per stage as the total: (large - small) / (rows large - rows small), from the profile of the best round
                    record.update(profile=profiles, stage_ms_per_row={
                        stage: (profiles["large"]["stage_ns"][stage] - profiles["small"]["stage_ns"][stage]) / 1e6 / (large - small)
                        for stage in ("pre", "model", "post")})
            with open(arguments.out, "a") as sink:
                sink.write(json.dumps(record) + "\n")
            print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
