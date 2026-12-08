#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""End-to-end time per row of the ML suite's UDFs in NES queries: INLINE (Codon) against IN_PROCESS (CPython).

Per case it writes a systest benchmark file and runs it in benchmark mode (one query at a time, Void sink, one worker
thread, single-node topology). Three query shapes:
- pre:  SELECT pre(input) FROM source
- post: SELECT post(model output) FROM source
- e2e:  SELECT post(...) FROM MODEL_INFERENCE(model, (SELECT ..., ASSERT_NOT_NULL(pre(input)) AS features FROM source));
        with a model.json in the case directory, one column per model input tensor, each made by a function of the pre
        module (e.g. the token ids by pre, the attention mask by mask(ids)), and the post on the output tensors it names
Variants: INLINE port (Codon, PYTHON_COMPAT), INLINE verbatim (only the post UDFs that Codon compiles), IN_PROCESS port
and IN_PROCESS verbatim (CPython of the bridge with the venv of --venv: the published code with its libraries).
Each query runs on a small and a large source (the case inputs repeated); the time per row is the difference of the two
times divided by the difference of the rows, so compile time (Codon), imports (CPython) and model registration are not in
it. Each variant has its own sources, sized from its per-row time in the bench.py results of --sizing (and a model time measured
with onnxruntime) so that it takes about --seconds on the large one, with at most --max-bytes of input.

Usage: e2e_bench.py --experiment E [--seconds 3] [--venv DIR] CASE_DIR...   (source env.sh first; commit first)
"""
import argparse
import base64
import glob
import json
import os
import re
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPOSITORY = os.path.abspath(os.path.join(HERE, "../../.."))
sys.path.insert(0, os.path.join(HERE, "..", "fuzz"))
import codon_diff  # noqa: E402

KIND_TYPES = {"INT64": "INT64", "VARSIZED": "VARSIZED", "BYTES": "VARSIZED"}


def git(*arguments):
    return subprocess.run(["git", "-C", REPOSITORY, *arguments], capture_output=True, text=True).stdout.strip()


def bench_times(experiments):
    """Per-row times of bench.py results (results/<E>-ml-bench.jsonl), later experiments override earlier ones."""
    times = {}
    lines = []
    for experiment in experiments:
        lines += open(os.path.join(HERE, "..", "results", f"{experiment}-ml-bench.jsonl"), encoding="utf-8").readlines()
    for line in lines:
        record = json.loads(line)
        # per variant: (execution, level) -> seconds per row; the Codon verbatim post is about the Codon port (E133)
        for key, variant in (("codon", ("INLINE", "port")), ("codon", ("INLINE", "verbatim")),
                             ("cpython_port", ("IN_PROCESS", "port")), ("cpython_verbatim", ("IN_PROCESS", "verbatim"))):
            if "median_ns_per_row" in record[key]:
                times[(record["case"], record["stage"], *variant)] = record[key]["median_ns_per_row"] / 1e9
    return times


def model_seconds(model_path, input_bytes):
    """One inference with onnxruntime, for sizing only (NES runs the model with OpenVINO)."""
    code = ("import sys,time,numpy as np,onnxruntime as ort\n"
            "s=ort.InferenceSession(sys.argv[1]); i=s.get_inputs()[0]\n"
            "shape=[d if isinstance(d,int) else 1 for d in i.shape]\n"
            "x=np.frombuffer(open(sys.argv[2],'rb').read(),dtype=np.float32).reshape(shape)\n"
            "s.run(None,{i.name:x}); t=time.perf_counter()\n"
            "for _ in range(3): s.run(None,{i.name:x})\n"
            "print((time.perf_counter()-t)/3)")
    tensor = os.path.join("/tmp", f"nes-e2e-tensor-{os.getpid()}.bin")
    open(tensor, "wb").write(input_bytes)
    completed = subprocess.run([*os.environ["ML_PYTHON"].split(), "-c", code, model_path, tensor], capture_output=True,
                               text=True, timeout=600)
    os.remove(tensor)
    return float(completed.stdout.strip().splitlines()[-1]) if completed.returncode == 0 else 0.05


SPEC_MODEL_CODE = r'''
import importlib.util, json, sys, time
import numpy as np, onnxruntime as ort
sys.path[:0] = json.loads(sys.argv[4])
spec = json.load(open(sys.argv[3]))
module_spec = importlib.util.spec_from_file_location("m", sys.argv[2])
m = importlib.util.module_from_spec(module_spec); module_spec.loader.exec_module(m)
row = json.load(open(sys.argv[5]))
values = {}
for tensor in spec["inputs"]:
    args = [row[int(a[1:])] if a.startswith("$") else values[a] for a in tensor["args"]]
    values[tensor["name"]] = getattr(m, tensor["function"])(*args)
session = ort.InferenceSession(sys.argv[1])
types = {"tensor(float)": np.float32, "tensor(double)": np.float64, "tensor(float16)": np.float16, "tensor(int64)": np.int64,
         "tensor(int32)": np.int32, "tensor(int8)": np.int8, "tensor(uint8)": np.uint8, "tensor(bool)": np.bool_}
feed = {}
for info, tensor in zip(session.get_inputs(), spec["inputs"]):
    data = np.frombuffer(values[tensor["name"]], dtype=types[info.type])
    shape = [d if isinstance(d, int) else None for d in info.shape]
    if len(shape) >= 2 and shape[0] is None:
        shape[0] = 1
    known = int(np.prod([d for d in shape if d is not None]))
    feed[info.name] = data.reshape([data.size // known if d is None else d for d in shape])
session.run(None, feed)
start = time.perf_counter()
for _ in range(3):
    session.run(None, feed)
print((time.perf_counter() - start) / 3)
'''


def spec_model_seconds(case, row_file):
    """One inference with onnxruntime on the inputs that the functions of model.json make from the first row (for sizing)."""
    completed = subprocess.run(
        [*os.environ["ML_PYTHON"].split(), "-c", SPEC_MODEL_CODE, case.model, os.path.join(case.directory, "port_pre.py"),
         os.path.join(case.directory, "model.json"), json.dumps(case.headers[("port", "pre")]["import_paths"]), row_file],
        capture_output=True, text=True, timeout=600)
    if completed.returncode != 0:
        print(f"{case.name}: model time not measured: {completed.stderr[-300:]}", flush=True)
        return 0.05
    return float(completed.stdout.strip().splitlines()[-1])


class Case:
    def __init__(self, directory):
        self.directory = os.path.normpath(directory)
        self.name = os.path.basename(self.directory)
        self.headers = {}
        for level in ("port", "verbatim"):
            for stage in ("pre", "post"):
                self.headers[(level, stage)] = codon_diff.parse_case(os.path.join(self.directory, f"{level}_{stage}.py"))
        self.pre_args = self.headers[("port", "pre")]["args"]
        self.post_args = self.headers[("port", "post")]["args"]
        self.pre_rows = self.headers[("port", "pre")]["inputs"]
        self.post_rows = self.headers[("port", "post")]["inputs"]
        self.model = os.path.join(os.environ["ML_MODELS"], self.name, "model.onnx")
        # model.json: the model's input tensors (each from a function of the pre module), its output tensors and what the
        # post takes; without it, one VARSIZED tensor in (the pre's result) and one out.
        spec_path = os.path.join(self.directory, "model.json")
        self.spec = json.load(open(spec_path, encoding="utf-8")) if os.path.exists(spec_path) else None
        if self.spec and "model" in self.spec:
            self.model = os.path.join(os.environ["ML_MODELS"], self.name, self.spec["model"])
        self.pre_rows = self.rows_without_errors("port_pre.py", self.pre_rows, self.pre_args)

    def rows_without_errors(self, file_name, rows, args):
        """The input rows on which the UDF does not raise in CPython: in a query an exception fails the query (the audio
        inputs have a row with a wrong sample rate on purpose)."""
        work = os.path.join("/tmp", f"nes-e2e-rows-{os.getpid()}.json")
        with open(work, "w", encoding="utf-8") as file:
            json.dump(rows, file)
        code = ("import importlib.util,json,sys,base64\n"
                "sys.path[:0]=json.loads(sys.argv[3])\n"
                "s=importlib.util.spec_from_file_location('m',sys.argv[1]);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)\n"
                "rows=json.load(open(sys.argv[2]));kinds=json.loads(sys.argv[4]);ok=[]\n"
                "for i,r in enumerate(rows):\n"
                "    r=[base64.b64decode(v['b64']) if k=='BYTES' else v for v,k in zip(r,kinds)]\n"
                "    try:\n        m.pre(*r); ok.append(i)\n    except Exception:\n        pass\n"
                "print(json.dumps(ok))")
        completed = subprocess.run([*os.environ["ML_PYTHON"].split(), "-c", code, os.path.join(self.directory, file_name), work,
                                    json.dumps(self.headers[("port", "pre")]["import_paths"]), json.dumps(args)],
                                   capture_output=True, text=True, timeout=600)
        os.remove(work)
        keep = json.loads(completed.stdout.strip().splitlines()[-1])
        if len(keep) < len(rows):
            print(f"{self.name}: {len(rows) - len(keep)} of {len(rows)} pre rows raise in CPython, left out", flush=True)
        return [rows[i] for i in keep]

    def pre_fields(self):
        return [f"a{i}" for i in range(len(self.pre_args))]

    def post_fields(self):
        return [f"b{i}" for i in range(len(self.post_args))]


def csv_value(value, kind):
    """INT64 as is; text and bytes as base64 (the query decodes them with FROM_BASE64), so that no comma breaks a line."""
    if kind == "INT64":
        return str(value)
    if kind == "BYTES":
        return value["b64"]
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


def expression(field, kind, raw_base64=False):
    if kind == "INT64":
        return field
    if raw_base64:  # pixels and audio samples are base64 text that the pre UDF decodes itself
        return field
    return f"FROM_BASE64({field})"


def raw_base64_args(case, args, rows):
    """The VARSIZED arguments that already hold base64 text (vision pixels, audio samples): the UDF takes them as they are."""
    raw = []
    for index, kind in enumerate(args):
        raw.append(kind == "VARSIZED" and case.name.startswith(("vision_", "audio_")) and index == len(args) - 1)
    return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--seconds", type=float, default=3.0)
    parser.add_argument("--venv", default="/data-ssd/lukas/nes-ml-venv-314")
    parser.add_argument("--build", default=os.path.join(REPOSITORY, "cmake-build-relwithdebinfo-libstdcxx-none"))
    parser.add_argument("--data", default="/dev/shm/nes-ml-e2e")
    parser.add_argument("--scratch", default="/tmp/nes-ml-e2e")
    parser.add_argument("--shapes", default="pre,post,e2e")
    parser.add_argument("--allow-dirty", action="store_true", help="for trial runs only: run with uncommitted changes")
    parser.add_argument("--sizing", default="E129", help="bench.py experiments (comma-separated) that size the sources")
    parser.add_argument("--codon-results", default="E132", help="run.sh experiments that say which verbatim posts Codon compiles")
    parser.add_argument("--keep-data", action="store_true", help="keep the generated inputs, e.g. to rerun the test file")
    parser.add_argument("--max-bytes", type=float, default=300e6, help="input bytes per source at most")
    parser.add_argument("cases", nargs="+")
    arguments = parser.parse_args()
    if git("status", "--porcelain", "--untracked-files=no") and not arguments.allow_dirty:
        raise SystemExit("There are uncommitted changes. Commit them first, so that the recorded commit says what was measured.")
    shapes = arguments.shapes.split(",")
    sizing = bench_times(arguments.sizing.split(","))
    results = os.path.join(HERE, "..", "results", arguments.experiment + "-ml-e2e.jsonl")

    for directory in arguments.cases:
        case = Case(directory)
        run_dir = os.path.join(arguments.scratch, f"{arguments.experiment}-{case.name}")
        shutil.rmtree(run_dir, ignore_errors=True)
        modules = os.path.join(run_dir, "modules")
        os.makedirs(modules)
        os.makedirs(os.path.join(run_dir, "work"))
        data_dir = os.path.join(arguments.data, case.name)
        shutil.rmtree(data_dir, ignore_errors=True)
        os.makedirs(data_dir)
        for level in ("port", "verbatim"):
            for stage in ("pre", "post"):
                shutil.copy(os.path.join(case.directory, f"{level}_{stage}.py"),
                            os.path.join(modules, f"{case.name}_{level}_{stage}.py"))

        # Sizes per variant: about --seconds on the large source, a quarter of it on the small one, from the per-row times of
        # --sizing (and a model time); at most --max-bytes of input per source.
        model_s = 0.0
        if "e2e" in shapes:
            row_file = os.path.join(run_dir, "first_pre_row.json")  # a file: an image row is too long for argv
            with open(row_file, "w", encoding="utf-8") as file:
                json.dump(case.pre_rows[0], file)
            pre_output = subprocess.run(
                [*os.environ["ML_PYTHON"].split(), "-c",
                 "import importlib.util,json,sys,base64\n"
                 f"sys.path[:0]={json.dumps(case.headers[('port', 'pre')]['import_paths'])}\n"
                 "s=importlib.util.spec_from_file_location('m',sys.argv[1]);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)\n"
                 "r=json.load(open(sys.argv[2]));sys.stdout.write(base64.b64encode(m.pre(*r)).decode())",
                 os.path.join(case.directory, "port_pre.py"), row_file],
                capture_output=True, text=True, timeout=600)
            if case.spec:
                model_s = spec_model_seconds(case, row_file)
            else:
                model_s = model_seconds(case.model, base64.b64decode(pre_output.stdout)) if pre_output.returncode == 0 else 0.05
        def signature(args, names):
            return ", ".join(f"{n} {KIND_TYPES[k]} NOT NULL" + (" BYTES" if k == "BYTES" else "") for n, k in zip(names, args))

        functions = []
        variants = {"pre": [], "post": []}
        for stage, args in (("pre", case.pre_args), ("post", case.post_args)):
            names = [f"p{i}" for i in range(len(args))]
            for level in ("port", "verbatim"):
                module = f"{case.name}_{level}_{stage}"
                entry = case.headers[(level, stage)]["entry"]
                ip = f"{stage}_{level}_ip"
                functions.append(f"CREATE FUNCTION {ip} ({signature(args, names)}) RETURNS VARSIZED EXECUTION IN_PROCESS "
                                 f"ENTRYPOINT '{module}.{entry}';")
                variants[stage].append(("IN_PROCESS", level, ip))
                inline_ok = level == "port" or (stage == "post" and verbatim_compiles(case.name, arguments.codon_results.split(",")))
                if inline_ok:
                    inline = f"{stage}_{level}_inline"
                    functions.append(f"CREATE FUNCTION {inline} ({signature(args, names)}) RETURNS VARSIZED EXECUTION INLINE "
                                     f"COMPILER CODON PYTHON_COMPAT ENTRYPOINT '{module}.{entry}';")
                    variants[stage].append(("INLINE", level, inline))

        raw_pre = raw_base64_args(case, case.pre_args, case.pre_rows)
        # model.json: one function per model input (the first is the pre itself, registered above), in both executions.
        spec_functions = {}
        if case.spec:
            for tensor in case.spec["inputs"]:
                function_name = tensor["function"]
                kinds = [case.pre_args[int(a[1:])] if a.startswith("$") else "BYTES" for a in tensor["args"]]
                names = [f"p{i}" for i in range(len(kinds))]
                for level in ("port", "verbatim"):
                    module = f"{case.name}_{level}_pre"
                    ip = f"in_{function_name}_{level}_ip"
                    functions.append(f"CREATE FUNCTION {ip} ({signature(kinds, names)}) RETURNS VARSIZED EXECUTION IN_PROCESS "
                                     f"ENTRYPOINT '{module}.{function_name}';")
                    spec_functions[(function_name, "IN_PROCESS", level)] = ip
                    if level == "port":
                        inline = f"in_{function_name}_{level}_inline"
                        functions.append(f"CREATE FUNCTION {inline} ({signature(kinds, names)}) RETURNS VARSIZED EXECUTION INLINE "
                                         f"COMPILER CODON PYTHON_COMPAT ENTRYPOINT '{module}.{function_name}';")
                        spec_functions[(function_name, "INLINE", level)] = inline

        def spec_argument(reference):
            if reference.startswith("$"):
                index = int(reference[1:])
                return expression(f"a{index}", case.pre_args[index], raw_pre[index])
            return reference

        def spec_e2e_sql(execution, level, post_function, source):
            """Each model input is a column of its own subquery (a later input may take an earlier one), then the model,
            then the post on its outputs and pass-through fields."""
            fields = case.pre_fields()
            inner = None
            done = []
            for tensor in case.spec["inputs"]:
                call = f"{spec_functions[(tensor['function'], execution, level)]}({', '.join(spec_argument(a) for a in tensor['args'])})"
                kept = ", ".join(fields + done)
                inner = f"SELECT {kept}, ASSERT_NOT_NULL({call}) AS {tensor['name']} FROM {source if inner is None else '(' + inner + ')'}"
                done.append(tensor["name"])
            post_args = ", ".join(spec_argument(a) for a in case.spec["post"]["args"])
            return f"SELECT {post_function}({post_args}) AS r FROM MODEL_INFERENCE(model, ({inner})) INTO Void();"

        pre_args_sql = ", ".join(expression(f, k, raw) for f, k, raw in zip(case.pre_fields(), case.pre_args, raw_pre))
        post_args_sql = ", ".join(expression(f, k) for f, k in zip(case.post_fields(), case.post_args))
        # In e2e the post UDF takes the model output (its last argument) and, before it, the first fields of the pre source
        # (text_ner: the text; vision_yolos, vision_segformer, vision_depth: width and height; text_qa: question and context).
        extra = len(case.post_args) - 1
        assert case.spec or case.post_args[:extra] == case.pre_args[:extra], (case.name, case.post_args, case.pre_args)
        passthrough = "".join(f"a{i}, " for i in range(extra))
        # model.json cases build their queries in spec_e2e_sql; their post may take more arguments than the pre has
        e2e_post_args = None if case.spec else \
            "".join(expression(f"a{i}", case.pre_args[i]) + ", " for i in range(extra)) + "probabilities"

        raw_pre = raw_base64_args(case, case.pre_args, case.pre_rows)
        sources = []
        counts = {}

        def add_sources(shape, execution, level, seconds_per_row):
            args, rows, raw = (case.post_args, case.post_rows, [False] * len(case.post_args)) if shape == "post" else \
                (case.pre_args, case.pre_rows, raw_pre)
            fields = case.post_fields() if shape == "post" else case.pre_fields()
            lines = [",".join(value if raw[k] else csv_value(value, kind) for k, (value, kind) in enumerate(zip(row, args)))
                     for row in rows]
            row_bytes = sum(len(line) + 1 for line in lines) / len(lines)
            large = int(arguments.seconds / max(seconds_per_row, 2e-6))
            large = max(16, min(large, int(arguments.max_bytes / row_bytes)))
            # whole multiples of the input rows, so that the rows of large - small are the inputs in equal parts (their costs differ)
            n = len(lines)
            large = max(4 * n, -(-large // n) * n)
            counts[(shape, execution, level)] = {"small": max(n, large // 4 // n * n), "large": large}
            names = {}
            for size in ("small", "large"):
                source = f"{shape}_{execution.lower()}_{level}_{size}"
                names[size] = source
                with open(os.path.join(data_dir, source + ".csv"), "w", encoding="utf-8") as file:
                    for index in range(counts[(shape, execution, level)][size]):
                        file.write(lines[index % len(lines)] + "\n")
                schema = ", ".join(f"{f} {KIND_TYPES[k]} NOT NULL" for f, k in zip(fields, args))
                sources.append(f"CREATE LOGICAL SOURCE {source}({schema});\nCREATE PHYSICAL SOURCE FOR {source} TYPE File;\n"
                               f"ATTACH FILE {case.name}/{source}.csv\n")
            return names

        def estimate(stage, execution, level):
            return sizing.get((case.name, stage, execution, level), 0.01)

        queries = []
        for shape in shapes:
            if shape in ("pre", "post"):
                for execution, level, function in variants[shape]:
                    names = add_sources(shape, execution, level, estimate(shape, execution, level))
                    for size in ("small", "large"):
                        sql = (f"SELECT {function}({pre_args_sql if shape == 'pre' else post_args_sql}) AS r "
                               f"FROM {names[size]} INTO Void();")
                        queries.append(dict(shape=shape, size=size, execution=execution, level=level, sql=sql))
            else:
                pairs = [("INLINE", "port", "pre_port_inline", "post_port_inline"),
                         ("IN_PROCESS", "verbatim", "pre_verbatim_ip", "post_verbatim_ip"),
                         ("IN_PROCESS", "port", "pre_port_ip", "post_port_ip")]
                for execution, level, pre_function, post_function in pairs:
                    seconds = estimate("pre", execution, level) + model_s + estimate("post", execution, level)
                    names = add_sources(shape, execution, level, seconds)
                    for size in ("small", "large"):
                        if case.spec:
                            sql = spec_e2e_sql(execution, level, post_function, names[size])
                        else:
                            sql = (f"SELECT {post_function}({e2e_post_args}) AS r FROM MODEL_INFERENCE(model, (SELECT {passthrough}"
                                   f"ASSERT_NOT_NULL({pre_function}({pre_args_sql})) AS features FROM {names[size]})) INTO Void();")
                        queries.append(dict(shape=shape, size=size, execution=execution, level=level, sql=sql))

        test = os.path.join(run_dir, f"{case.name}.test")
        with open(test, "w", encoding="utf-8") as file:
            file.write(f"# name: ml/{case.name}.test\n# description: generated by e2e_bench.py\n# groups: [benchmark]\n\n")
            file.write("\n".join(sources) + "\n")
            if "e2e" in shapes and case.spec:
                inputs = ", ".join(f"{t['name']} VARSIZED" for t in case.spec["inputs"])
                outputs = ", ".join(f"{name} VARSIZED" for name in case.spec["outputs"])
                file.write(f"CREATE MODEL model ('{case.model}')\nINPUT ({inputs})\nOUTPUT ({outputs});\n\n")
            elif "e2e" in shapes:
                file.write(f"CREATE MODEL model ('{case.model}')\nINPUT (features VARSIZED)\nOUTPUT (probabilities VARSIZED);\n\n")
            file.write("\n".join(functions) + "\n\n")
            for query in queries:
                file.write(query["sql"] + "\n----\n\n")

        environment = dict(os.environ, HF_HUB_OFFLINE="1")
        import_paths = [argument for directory in (modules, os.path.join(HERE, "lib"), os.path.join(HERE, "generated"))
                        for argument in ("--udf-import-path", directory)]
        command = [os.path.join(arguments.build, "nes-systests/systest/systest"), "-t", test, *import_paths, "--data", arguments.data,
                   "--workingDir", os.path.join(run_dir, "work"), "--log-path", os.path.join(run_dir, "log.txt"),
                   "-b", "--benchmark-rounds", "1", "-c", os.path.join(HERE, "..", "harness", "single-node.yaml"), "--",
                   "--worker.query_engine.number_of_worker_threads=1", f"--worker.python_udf.venv={arguments.venv}",
                   "--worker.python_udf.compile_cache=false"]
        started = time.time()
        with open(os.path.join(run_dir, "out.txt"), "w") as output:
            return_code = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT).returncode
        times = {}
        for path in glob.glob(os.path.join(run_dir, "work", "**", "BenchmarkResults.json"), recursive=True):
            for entry in json.load(open(path)):
                times[int(entry["query name"].rsplit(":", 1)[1])] = entry["time"]
        failures = re.findall(r"FAIL\s+\S+:(\d+)[^\n]*", open(os.path.join(run_dir, "out.txt")).read())
        common = dict(experiment=arguments.experiment, case=case.name, commit=git("rev-parse", "HEAD"), command=command,
                      venv=arguments.venv, return_code=return_code, wall_seconds=round(time.time() - started, 1))
        by_variant = {}
        for number, query in enumerate(queries, start=1):
            by_variant.setdefault((query["shape"], query["execution"], query["level"]), {})[query["size"]] = (number, query)
        with open(results, "a", encoding="utf-8") as out:
            for (shape, execution, level), sizes in by_variant.items():
                (n_small, q_small), (n_large, q_large) = sizes["small"], sizes["large"]
                record = dict(common, shape=shape, execution=execution, level=level, sql=q_large["sql"],
                              rows_small=counts[(shape, execution, level)]["small"],
                              rows_large=counts[(shape, execution, level)]["large"],
                              seconds_small=times.get(n_small), seconds_large=times.get(n_large))
                if record["seconds_small"] is not None and record["seconds_large"] is not None:
                    record["seconds_per_row"] = (record["seconds_large"] - record["seconds_small"]) / \
                        (record["rows_large"] - record["rows_small"])
                else:
                    record["error"] = "query failed" if str(n_small) in failures or str(n_large) in failures else "no time"
                out.write(json.dumps(record) + "\n")
                print(f"{case.name:22} {shape:4} {execution:10} {level:8} "
                      f"{record.get('seconds_per_row', float('nan')) * 1e3:10.3f} ms/row  "
                      f"({record['rows_small']}/{record['rows_large']} rows, {record['seconds_small']}/{record['seconds_large']} s)"
                      f"{'  ' + record['error'] if 'error' in record else ''}", flush=True)
        print(f"{case.name}: return code {return_code}, {round(time.time() - started)} s", flush=True)
        if not arguments.keep_data:
            shutil.rmtree(data_dir, ignore_errors=True)  # the inputs can take gigabytes of the RAM disk


def verbatim_compiles(case_name, experiments):
    """Whether the verbatim post compiled with Codon in the run.sh results of the experiments (the last record counts)."""
    status = None
    for experiment in experiments:
        for line in open(os.path.join(HERE, "..", "results", f"{experiment}-ml-codon.jsonl"), encoding="utf-8"):
            record = json.loads(line)
            if record["case"].endswith(f"{case_name}/verbatim_post.py"):
                status = record["status"]
    return status == "ok"


if __name__ == "__main__":
    main()
