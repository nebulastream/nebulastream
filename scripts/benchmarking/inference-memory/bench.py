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

"""Memory of the worker and of the frontend per model, single node, single query, in three variants:

  base   the same query without the model, run with the main binaries, or the dev ones without them  (persistent)
  main   the inference query, run with the binaries built from main; only with --main-*          (persistent)
  dev    the inference query, run with the binaries of the change under work, once per --modes config  (re-run every invocation)

Persistent variants are stored in --store (results/persistent.json), keyed by the worker settings, K and T. They are
measured once and then reused. Without --main-repl/--main-worker, main is not run and not shown.

Per run: start nes-single-node-worker, pipe a SQL script into nes-repl (gRPC frontend, waits for the query to end),
sample every --interval: worker RssAnon, nes-repl RssAnon, ovc VmRSS (child of nes-repl), sink file size.
"during" = samples while the sink grows, i.e. while the worker produces tuples (all compiled models alive).
A run is rejected unless nes-repl exits 0, the worker is alive, the sink holds rows * K tuples,
and the "during" window has at least --min-samples samples.
"""
import argparse
import json
import math
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import time
from datetime import datetime
from pathlib import Path

import numpy as np

HERE = Path(__file__).parent
DATA = HERE / "data"
INPUT = DATA / "input-repl"
MODELS = json.loads((DATA / "model" / "models.json").read_text())
for m in MODELS.values():
    m.setdefault("path", None)
# Models from the NebulaStream repo, so that numbers can be reproduced from the repo. S_bytes is the ONNX file size,
# an approximation of the converted model's size.
NES_REPO = Path(os.environ.get("NES_REPO", HERE.resolve().parents[2]))
REPO_MODELS = {
    "iris": {"kind": "floats", "inputs": 4, "outputs": 3, "path": NES_REPO / "nes-systests/testdata/model/iris.onnx"},
}
for name, m in REPO_MODELS.items():
    if m["path"].exists():
        MODELS[name] = {**m, "S_bytes": m["path"].stat().st_size}
MIB = 2**20
DEFAULT_MODEL_MEMORY = 512 * MIB  # worker default of model_memory_in_bytes
HOST, DATA_ADDRESS = "localhost:8080", "localhost:9090"


def model_path(model: str) -> Path:
    return MODELS[model]["path"] or DATA / "model" / f"{model}.onnx"


def input_floats(model: str) -> int:
    """Float columns of the input: the model's inputs, 16 for the generated MLPs."""
    return MODELS[model].get("inputs", 16)


def write_input(rows: int, model: str) -> Path:
    name = "mlp" if input_floats(model) == 16 else f"floats{input_floats(model)}"
    path = INPUT / f"{name}_{rows}.csv"
    if path.exists():
        return path
    INPUT.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(7).random((1000, input_floats(model)))
    block = "\n".join(",".join(f"{v:.6f}" for v in row) for row in rng) + "\n"
    tmp = path.with_suffix(".tmp")
    with tmp.open("w") as f:
        for _ in range(rows // 1000):
            f.write(block)
        f.write("".join(block.splitlines(keepends=True)[: rows % 1000]))
    tmp.rename(path)
    return path


def write_sql(path: Path, model: str, input_path: Path, sink_path: Path, uses: int, with_model: bool) -> None:
    source = ", ".join(f"f{i} FLOAT32 NOT NULL" for i in range(input_floats(model)))
    branch = "SELECT o0 FROM MODEL_INFERENCE(m, stream)" if with_model else "SELECT f0 AS o0 FROM stream"
    lines = [
        f"CREATE WORKER '{HOST}' SET ('{DATA_ADDRESS}' AS DATA);",
        f"CREATE LOGICAL SOURCE stream({source});",
        f"CREATE PHYSICAL SOURCE FOR stream TYPE File SET('{input_path}' AS \"SOURCE\".FILE_PATH, '{HOST}' AS \"SOURCE\".\"HOST\", "
        f"'CSV' AS INPUT_FORMATTER.\"TYPE\", '\\n' AS INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS INPUT_FORMATTER.FIELD_DELIMITER);",
        f"CREATE SINK result(o0 FLOAT32 NOT NULL) TYPE File SET('{sink_path}' AS \"SINK\".FILE_PATH, '{HOST}' AS \"SINK\".\"HOST\", "
        f"'CSV' AS \"SINK\".OUTPUT_FORMAT);",
    ]
    if with_model:
        model_in = ", ".join(f"f{i} FLOAT32" for i in range(input_floats(model)))
        model_out = ", ".join(f"o{i} FLOAT32" for i in range(MODELS[model]["outputs"]))
        lines.append(f"CREATE MODEL m ('{model_path(model)}') INPUT ({model_in}) OUTPUT ({model_out});")
    lines.append(" UNION ".join([branch] * uses) + " INTO result;")
    path.write_text("\n".join(lines) + "\n")


def status_kib(pid: int, key: str):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith(key + ":"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def descendants(pid: int) -> list[int]:
    result, stack = [], [pid]
    while stack:
        current = stack.pop()
        try:
            tasks = os.listdir(f"/proc/{current}/task")
        except OSError:
            continue
        for task in tasks:
            try:
                children = [int(c) for c in Path(f"/proc/{current}/task/{task}/children").read_text().split()]
            except OSError:
                continue
            result += children
            stack += children
    return result


def port_open(address: str) -> bool:
    host, port = address.rsplit(":", 1)
    with socket.socket() as s:
        s.settimeout(0.2)
        return s.connect_ex((host, int(port))) == 0


def stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def parse_config(text: str) -> tuple:
    """THROUGHPUT or MEMORY -> (name, mode)."""
    mode = text.upper()
    if mode not in ("THROUGHPUT", "MEMORY"):
        raise argparse.ArgumentTypeError(f"{text}: expected THROUGHPUT or MEMORY")
    return mode, mode


def dev_worker_args(args, config: tuple) -> list:
    """Worker options only the dev build knows (model inference mode and model memory budget)."""
    _, mode = config
    extra = []
    if mode is not None:
        extra.append(f"--worker.default_query_execution.model_inference.mode={mode}")
    if args.model_memory is not None:
        extra.append(f"--worker.model_memory_in_bytes={args.model_memory}")
    return extra


CHOICE = re.compile(r"MODEL_INFERENCE: mode=(\w+), case=(\w+), streams=(\d+), model=(\d+)B, stream memory estimate=(\d+)B, "
                    r"worker threads=(\d+), reserved=(\d+)B")


def read_choices(workdir: Path) -> list:
    """Per MODEL_INFERENCE operator: the case the dev worker chose and the bytes it reserved (from its log)."""
    choices = []
    for log in (workdir / "singleNodeWorker.log", workdir / "worker.out"):
        if log.exists():
            for m in CHOICE.finditer(log.read_text(errors="replace")):
                choices.append({"mode": m[1], "case": m[2], "streams": int(m[3]), "model": int(m[4]),
                                "stream_estimate": int(m[5]), "reserved": int(m[7])})
            if choices:
                break
    return choices


MARKER = re.compile(r"^\[peak-trace\] (\d+) (.*)$", re.MULTILINE)


def read_markers(workdir: Path, start: float) -> list:
    """(seconds since the frontend started, label) of the worker's [peak-trace] lines; both use CLOCK_MONOTONIC."""
    out = workdir / "worker.out"
    if not out.exists():
        return []
    return sorted((int(m[1]) / 1e9 - start, m[2]) for m in MARKER.finditer(out.read_text(errors="replace")))


def phases(trace: list, markers: list, first_output: float) -> list:
    """Per phase between consecutive markers (the last ends at the first output): start, end, label, worker memory
    at the start, and the maximum within the phase, in MiB."""
    if not markers:
        return []
    bounds = [(0.0, "until the first marker: frontend, gRPC transfer and protobuf parsing")] + markers + [(first_output, "first output")]
    result = []
    for (begin, label), (end, _) in zip(bounds, bounds[1:]):
        before = [w for t, w in trace if t <= begin]
        inside = [w for t, w in trace if begin <= t <= end]
        at_start = before[-1] if before else (inside[0] if inside else float("nan"))
        result.append({"begin": begin, "end": end, "label": label, "at_start": at_start,
                       "max": max(inside) if inside else at_start})
    return result


STAGES = (("grpc: deserialize", "deserialize"), ("model:", "deserialize"), ("worker:", "compile query"),
          ("grpc: start query", "pipeline setup"), ("engine:", "pipeline setup"), ("openvino:", "pipeline setup"))


def stage(label: str) -> str:
    """Short category of the phase that starts at a [peak-trace] marker."""
    return next((s for prefix, s in STAGES if label.startswith(prefix)), label.split(":")[0])


def peak_in(r: dict):
    """Category of the phase that contains the run's peak sample; None for stored runs without a trace."""
    if "trace" not in r:
        return None
    if r["peak_at"] >= r["first_output"]:
        return "running"
    if not r["markers"]:
        return "deploy"
    before = [label for t, label in r["markers"] if t <= r["peak_at"]]
    return stage(before[-1]) if before else "transfer"


def deploy_peak(r: dict):
    """Worker maximum before the first output; None for stored runs without a trace."""
    if "trace" not in r:
        return None
    return max((w for t, w in r["trace"] if t < r["first_output"]), default=None)


def run(args, bins: dict, model: str, rows: int, uses: int, with_model: bool, threads: int, workdir: Path, label: str, extra_worker_args=()) -> dict:
    """One worker + one nes-repl. Returns the measurements, or {"ok": False, "reason", "log"}."""
    for address in (HOST, DATA_ADDRESS):
        if port_open(address):
            raise SystemExit(f"{address} is in use by another process; stop it, the measured worker must be the only one")
    workdir.mkdir(parents=True, exist_ok=True)
    sql, sink = workdir / "query.sql", workdir / "out.csv"
    write_sql(sql, model, write_input(rows, model), sink, uses, with_model)
    worker_cmd = [bins["worker"], "--", f"--grpc={HOST}", f"--data_address={DATA_ADDRESS}",
                  f"--worker.query_engine.number_of_worker_threads={threads}",
                  f"--worker.total_memory_in_bytes={args.total_memory}",
                  f"--worker.unpooled_memory_fraction={args.unpooled_fraction}",
                  f"--worker.default_max_inflight_buffers={args.inflight}",
                  f"--worker.default_query_execution.operator_buffer_size={args.buffer_size}",
                  f"--worker.default_query_execution.page_size={args.buffer_size}", *extra_worker_args]
    repl_cmd = [bins["repl"], "-s", HOST, "-f", "JSON", "-e", "FAIL_FAST", "--on-exit", "WAIT_FOR_QUERY_TERMINATION"]
    fail = lambda reason: {"ok": False, "reason": reason, "log": str(workdir)}
    samples = []  # (seconds, worker RssAnon MiB, repl RssAnon MiB, ovc VmRSS MiB, sink bytes)
    with (workdir / "worker.out").open("w") as wout, (workdir / "repl.out").open("w") as rout, sql.open() as rin:
        worker = subprocess.Popen(worker_cmd, stdout=wout, stderr=subprocess.STDOUT, cwd=workdir)
        repl = None
        try:
            deadline = time.monotonic() + 30
            while not port_open(HOST):
                if worker.poll() is not None or time.monotonic() > deadline:
                    return fail("worker did not open its gRPC port")
                time.sleep(0.05)
            time.sleep(0.3)
            worker_exe = os.readlink(f"/proc/{worker.pid}/exe")
            start = time.monotonic()
            repl = subprocess.Popen(repl_cmd, stdin=rin, stdout=rout, stderr=subprocess.STDOUT, cwd=workdir)
            while repl.poll() is None:
                if time.monotonic() - start > args.query_timeout:
                    return fail(f"timeout after {args.query_timeout} s")
                w, r = status_kib(worker.pid, "RssAnon"), status_kib(repl.pid, "RssAnon")
                if w is not None and r is not None:
                    ovc = sum(status_kib(c, "VmRSS") or 0 for c in descendants(repl.pid))
                    size = sink.stat().st_size if sink.exists() else 0
                    samples.append((time.monotonic() - start, w / 1024, r / 1024, ovc / 1024, size))
                time.sleep(args.interval)
            if repl.returncode != 0:
                return fail(f"nes-repl exited with {repl.returncode}")
            if worker.poll() is not None:
                return fail(f"worker died with {worker.returncode}")
        finally:
            if repl is not None:
                stop(repl)
            stop(worker)

    tuples = -1
    if sink.exists():
        with sink.open() as f:
            tuples = sum(1 for _ in f) - 1
    if tuples != rows * uses:
        return fail(f"sink holds {tuples} tuples, expected {rows * uses} (query failed on the worker, see singleNodeWorker.log)")

    # Window: from the first growth after the sink's first content (header) until the sink reaches its final size.
    sizes = [s[4] for s in samples]
    final = sizes[-1] if sizes else 0
    if final == 0:
        return fail("sink stayed empty while nes-repl was running")
    first_content = next(i for i, s in enumerate(sizes) if s > 0)
    begin = next((i for i in range(first_content, len(sizes)) if sizes[i] > sizes[first_content]), first_content)
    end = next(i for i, s in enumerate(sizes) if s == final)
    window = range(begin, end + 1)
    if len(window) < args.min_samples:
        return {**fail(f"query produced output for only {len(window)} samples (< {args.min_samples}); input too small"),
                "too_short": True}
    if args.show_worker_output:
        for line in (workdir / "worker.out").read_text().splitlines():
            print(f"  [worker {label}] {line}")
    choices = read_choices(workdir)
    markers = read_markers(workdir, start)
    trace = [(round(t, 4), round(w, 1)) for t, w, *_ in samples]
    first_output = samples[first_content][0]
    peak_at = max(samples, key=lambda x: x[1])[0]
    shutil.rmtree(workdir)
    return {
        "ok": True,
        "choices": choices,
        "trace": trace,
        "markers": markers,
        "first_output": first_output,
        "peak_at": peak_at,
        "worker_exe": worker_exe,
        "w_during": statistics.median(samples[i][1] for i in window),
        "w_peak": max(s[1] for s in samples),
        "f_during": statistics.median(samples[i][2] for i in window),
        "f_peak": max(s[2] for s in samples),
        "ovc_peak": max(s[3] for s in samples),
        "seconds": samples[end][0] - samples[begin][0],
        "window_samples": len(window),
    }


def calibrate(args, bins: dict, model: str, with_model: bool, start_rows: int, work: Path) -> int:
    """Rows so that the query (K=1, T=1) produces output for about --target-seconds."""
    rows = start_rows
    for _ in range(6):
        r = run(args, bins, model, rows, 1, with_model, 1, work / f"calib_{model}_{'model' if with_model else 'base'}_{rows}", "calibration")
        if r["ok"] and r["seconds"] >= args.target_seconds / 4:
            return math.ceil(rows * args.target_seconds / r["seconds"])
        if not r["ok"] and not r.get("too_short"):
            raise SystemExit(f"calibration failed: {r['reason']}, see {r['log']}")
        if not r["ok"]:
            shutil.rmtree(r["log"])
        rows *= 10
    raise SystemExit("calibration did not reach the target duration")


def med(runs, key):
    return statistics.median(r[key] for r in runs)


def spread(runs, key):
    values = [r[key] for r in runs]
    return (max(values) - min(values)) / 2


def cell(values, fmt=".1f") -> str:
    """Median over the runs, with ! when half their range exceeds 5% of it."""
    values = [v for v in values if v is not None]
    if not values:
        return ""
    m = statistics.median(values)
    return f"{m:{fmt}}" + ("!" if (max(values) - min(values)) / 2 > 0.05 * abs(m) else "")


def aligned(header: list, rows: list, left: int = 1) -> str:
    """Plain text table; the first `left` columns are left-aligned."""
    widths = [max(len(c) for c in column) for column in zip(header, *rows)]
    return "\n".join("  ".join(c.ljust(w) if i < left else c.rjust(w) for i, (c, w) in enumerate(zip(line, widths)))
                     for line in [header, *rows]) + "\n"


def markdown(header: list, rows: list) -> str:
    return "\n".join("| " + " | ".join(line) + " |" for line in [header, ["---"] * len(header), *rows]) + "\n"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--main-repl", help="nes-repl built from main; omit to evaluate only the dev branch (base then runs on dev)")
    p.add_argument("--main-worker", help="nes-single-node-worker built from main")
    p.add_argument("--dev-repl", help="nes-repl with the change under work (omit to run only base and main)")
    p.add_argument("--dev-worker", help="nes-single-node-worker with the change under work")
    p.add_argument("--refresh", action="store_true", help="re-measure base and main with the main binaries")
    p.add_argument("--store", type=Path, default=HERE / "results" / "persistent.json", help="file with stored base/main runs")
    model_names = [m for m in MODELS if MODELS[m]["kind"] != "cnn"]
    p.add_argument("--models", nargs="+", choices=model_names,
                   help="generated MLPs, or iris from the NebulaStream repo ($NES_REPO, default: the repo of this script); "
                        "default mlp_48m")
    p.add_argument("--model", choices=model_names, help="same as --models with one model")
    p.add_argument("--threads", type=int, nargs="+", default=[1, 2, 4, 8])
    p.add_argument("--uses", type=int, nargs="+", default=[1, 3])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--target-seconds", type=float, default=2.0, help="output duration at K=1, T=1")
    p.add_argument("--min-samples", type=int, default=10, help="minimum samples while the query produces output")
    p.add_argument("--total-memory", type=int, default=32 * MIB, help="worker buffer budget in bytes")
    p.add_argument("--buffer-size", type=int, default=1024, help="operator buffer and page size in bytes")
    p.add_argument("--unpooled-fraction", type=float, default=0.5, help="share of the budget for unpooled buffers")
    p.add_argument("--inflight", type=int, default=64, help="buffers a source may have in flight")
    p.add_argument("--query-timeout", type=int, default=600)
    p.add_argument("--interval", type=float, default=0.01)
    p.add_argument("--modes", type=parse_config, nargs="+", metavar="MODE",
                   help="dev only: one dev run per model inference mode, THROUGHPUT and/or MEMORY; omit for the worker default")
    p.add_argument("--model-memory", type=int, help="dev only: model_memory_in_bytes; omit for the worker default (512 MiB)")
    p.add_argument("--show-worker-output", action="store_true", help="print the worker's stdout/stderr after each run")
    p.add_argument("--tag", help="name of the dev build in the per-commit table (default: git describe --always --dirty of $NES_REPO); "
                                 "dev runs are stored under it")
    args = p.parse_args()
    if args.tag is None:
        described = subprocess.run(["git", "-C", str(NES_REPO), "describe", "--always", "--dirty"], capture_output=True, text=True)
        args.tag = described.stdout.strip() or "dev"

    if args.models and args.model:
        raise SystemExit("pass --models or --model, not both")
    models = args.models or [args.model or "mlp_48m"]
    configs = args.modes or [("default", None)]
    if bool(args.dev_repl) != bool(args.dev_worker):
        raise SystemExit("pass both --dev-repl and --dev-worker, or neither")
    if bool(args.main_repl) != bool(args.main_worker):
        raise SystemExit("pass both --main-repl and --main-worker, or neither")
    binaries = {}
    if args.main_worker:
        binaries["base"] = binaries["main"] = {"repl": args.main_repl, "worker": args.main_worker}
    if args.dev_worker:
        binaries["dev"] = {"repl": args.dev_repl, "worker": args.dev_worker}
        # Without main binaries, the base query (no model) and the calibration run on the dev binaries.
        binaries.setdefault("base", binaries["dev"])
    for bins in binaries.values():
        for binary in bins.values():
            if not os.access(binary, os.X_OK):
                raise SystemExit(f"{binary} is not executable")
    if shutil.which("ovc") is None:
        raise SystemExit("ovc is not on PATH")
    if not binaries:
        raise SystemExit("pass --dev-repl/--dev-worker (and optionally --main-repl/--main-worker)")
    # (variant, dev config); the variant names the binaries by its first word
    variants = [("base", None)] + ([("main", None)] if "main" in binaries else []) + \
        ([(f"dev {c[0]}", c) for c in configs] if "dev" in binaries else [])
    store = json.loads(args.store.read_text()) if args.store.exists() else {}

    def save() -> None:
        args.store.parent.mkdir(parents=True, exist_ok=True)
        tmp = args.store.with_suffix(".tmp")
        tmp.write_text(json.dumps(store, indent=1))
        tmp.rename(args.store)

    out = HERE / "results" / datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    work = out / "work"
    work.mkdir(parents=True)
    traces = out / "traces"
    traces.mkdir()
    raw = (out / "raw.jsonl").open("w")
    summary, frontend = out / "summary.md", out / "frontend.txt"

    model_memory = "default" if args.model_memory is None else f"{args.model_memory / MIB:.0f} MiB"
    print(f"worker: total_memory {args.total_memory / MIB:.1f} MiB, unpooled {args.unpooled_fraction}, buffer {args.buffer_size} B, "
          f"inflight {args.inflight}, threads {' '.join(map(str, args.threads))}, uses {' '.join(map(str, args.uses))}, "
          f"model memory {model_memory}; {args.repeats} runs, sampled every {args.interval * 1000:.0f} ms"
          f"{'; refresh' if args.refresh else ''}")
    print("binaries: " + "; ".join(f"{v} {os.path.realpath(b['worker'])} {os.path.realpath(b['repl'])}"
                                   for v, b in binaries.items() if v != "base"))
    print(f"output: {out}; dev tag {args.tag}", flush=True)

    for model in models:
        S = MODELS[model]["S_bytes"] / MIB
        settings = {"model": model, "S_bytes": MODELS[model]["S_bytes"], "total_memory": args.total_memory,
                    "unpooled_fraction": args.unpooled_fraction, "buffer_size": args.buffer_size, "inflight": args.inflight,
                    "interval": args.interval, "target_seconds": args.target_seconds, "min_samples": args.min_samples}

        def key(*parts) -> str:
            return json.dumps([settings, *parts], sort_keys=True)

        rows = {}
        for kind, with_model, start_rows in (("model", True, 1000), ("base", False, 100000)):
            k = key("calibration", kind)
            if k in store and not args.refresh:
                rows[kind] = store[k]
                continue
            print(f"{model} calibrating {kind} input ...", flush=True)
            rows[kind] = calibrate(args, binaries["base"], model, with_model, start_rows, work)
            store[k] = rows[kind]
            save()

        for k in args.uses:
            for t in args.threads:
                results = {}
                for v, config in variants:
                    with_model = v != "base"
                    n_rows = rows["model" if with_model else "base"]
                    persistent = config is None
                    rkey = key("runs", v, k, t, n_rows)
                    stored = store.get(rkey, {}).get("runs", []) if persistent and not args.refresh else []
                    missing = max(args.repeats - len(stored), 0)
                    name = f"{model} K={k} T={t} {v}"
                    if missing:
                        print(f"{name} ... {missing} run{'s' if missing > 1 else ''}", flush=True)
                    fresh = [run(args, binaries[v.split()[0]], model, n_rows, k, with_model, t,
                                 work / f"{model}_{v.replace(' ', '_')}_k{k}_t{t}_{i}", name,
                                 dev_worker_args(args, config) if config else ())
                             for i in range(missing)]
                    for r in fresh:
                        raw.write(json.dumps({"model": model, "variant": v, "K": k, "T": t, "rows": n_rows, **r}) + "\n")
                    raw.flush()
                    bad = [r for r in fresh if not r["ok"]]
                    for r in bad:
                        print(f"FAILED {name}: {r['reason']} ({r['log']})", flush=True)
                    if bad:
                        continue
                    if persistent and fresh:
                        store[rkey] = {"runs": stored + fresh, "source": f"{out.name}, {os.path.realpath(binaries[v]['worker'])}"}
                        save()
                    results[v] = (stored + fresh)[: args.repeats]

                def tps(v, r):
                    return rows["base" if v == "base" else "model"] * k / r["seconds"]

                # Hard limit: the worker may grow by at most total_memory_in_bytes + model_memory_in_bytes over its idle size.
                limit = (args.total_memory + (args.model_memory if args.model_memory is not None else DEFAULT_MODEL_MEMORY)) / MIB
                base = results.get("base")
                title = f"{model} K={k} T={t}: S = {S:.3g} MiB, limit = {limit:.0f} MiB, base "
                title += (f"{cell([r['w_during'] for r in base])} MiB during, {cell([tps('base', r) for r in base], '.0f')} tuples/s"
                          if base else "FAILED")
                copy = results.get("dev THROUGHPUT")
                copy_tps = statistics.median(tps("dev", r) for r in copy) if copy else None
                def verdict(during_uses, deploy_uses, peak_uses):
                    """Hard limit over all runs: while running, at the deployment peak, or at a later peak."""
                    worst = lambda uses: max((u for u in uses if u is not None), default=0)
                    if worst(during_uses) > 1:
                        return "OVER while running"
                    if worst(deploy_uses) > 1:
                        return "OVER at deployment"
                    if worst(peak_uses) > 1:
                        return "OVER at peak"
                    return "within"

                header = ["config", "case/N", "model /S", "peak /S", "deploy peak /S", "peak in", "during/limit", "peak/limit", "limit",
                          "tuples/s", "vs THROUGHPUT"]
                table = []
                for v, config in variants[1:]:
                    runs = results.get(v)
                    if runs is None:
                        table.append([v.split()[-1], "FAILED"] + [""] * 9)
                        continue
                    choices = runs[0].get("choices") or []
                    case = ",".join(sorted({f"{c['case']}/{c['streams']}" for c in choices})) or ("?" if config else "-")
                    b = med(base, "w_during") if base else None
                    above = lambda values: [None if x is None or b is None else x - b for x in values]
                    noise = max(spread(base, "w_during"), 1.0) if base else 1.0
                    per_s = lambda values: [None if x is None or k * S < 4 * noise else x / S for x in above(values)]
                    use = [None if "trace" not in r else (r["w_peak"] - r["trace"][0][1]) / limit for r in runs]
                    steady = [None if "trace" not in r else (r["w_during"] - r["trace"][0][1]) / limit for r in runs]
                    deploy_use = [None if "trace" not in r or deploy_peak(r) is None else (deploy_peak(r) - r["trace"][0][1]) / limit
                                  for r in runs]
                    speed = [tps(v, r) for r in runs]
                    table.append([v.split()[-1], case, cell(per_s(r["w_during"] for r in runs), ".2f"),
                                  cell(per_s(r["w_peak"] for r in runs), ".2f"), cell(per_s(deploy_peak(r) for r in runs), ".2f"),
                                  "/".join(dict.fromkeys(filter(None, map(peak_in, runs)))),
                                  cell(steady, ".2f"), cell(use, ".2f"),
                                  verdict(steady, deploy_use, use) if any(u is not None for u in use) else "", cell(speed, ".0f"),
                                  f"{statistics.median(speed) / copy_tps:.2f}x" if copy_tps else ""])
                print(f"\n{title}\n{aligned(header, table, 2)}", flush=True)
                with summary.open("a") as f:
                    f.write(f"## {title}\n\n{markdown(header, table)}\n")

                fheader = ["variant", "during MiB", "±", "peak MiB", "model MiB", "/S", "ovc peak MiB"]
                ftable = []
                for v, config in variants:
                    runs = results.get(v)
                    if runs is None:
                        ftable.append([v, "FAILED"] + [""] * 5)
                        continue
                    during = med(runs, "f_during")
                    diff = during - med(base, "f_during") if base and v != "base" else None
                    ftable.append([v, f"{during:.1f}", f"{spread(runs, 'f_during'):.1f}", f"{med(runs, 'f_peak'):.1f}",
                                   "" if diff is None else f"{diff:.1f}", "" if diff is None else f"{diff / S:.2f}",
                                   f"{med(runs, 'ovc_peak'):.1f}" if v != "base" else ""])
                with frontend.open("a") as f:
                    f.write(f"{model} K={k} T={t}: nes-repl RssAnon, ovc VmRSS\n{aligned(fheader, ftable)}\n")

                # Per-commit: store this invocation's dev runs under the tag, then show every stored tag of these settings.
                b = med(base, "w_during") if base else None
                noise = max(spread(base, "w_during"), 1.0) if base else 1.0
                per_s_ok = k * S >= 4 * noise  # model memory well above the run-to-run variation of the worker
                for v, config in variants:
                    if config is None or v not in results:
                        continue
                    store[key("tagged", args.tag, v.split()[-1], k, t, rows["model"], limit)] = {
                        "source": out.name,
                        "runs": [{"w_during": r["w_during"], "w_peak": r["w_peak"], "deploy": deploy_peak(r), "idle": r["trace"][0][1],
                                  "seconds": r["seconds"], "choices": r.get("choices") or []} for r in results[v]]}
                save()

                def relative(value):
                    return "n/a" if b is None or not per_s_ok else f"{(value - b) / S:.2f}"

                cheader = ["tag", "config", "limit MiB", "model /S", "deploy peak /S", "peak /S", "during/limit", "peak/limit", "limit",
                           "tuples/s"]
                ctable = []
                if "main" in results or key("runs", "main", k, t, rows["model"]) in store:
                    main_runs = results.get("main") or store[key("runs", "main", k, t, rows["model"])]["runs"][: args.repeats]
                    ctable.append(["main", "-", "-", relative(med(main_runs, "w_during")), "", relative(med(main_runs, "w_peak")), "", "",
                                   "no budget", f"{statistics.median(tps('main', r) for r in main_runs):.0f}"])
                for stored_key, entry in store.items():
                    parts = json.loads(stored_key)
                    if parts[0] != settings or parts[1] != "tagged" or parts[4:7] != [k, t, rows["model"]]:
                        continue
                    tag, config_name, stored_limit = parts[2], parts[3], parts[7]
                    truns = entry["runs"]
                    deploys = [r["deploy"] for r in truns if r["deploy"] is not None]
                    during_uses = [(r["w_during"] - r["idle"]) / stored_limit for r in truns]
                    peak_uses = [(r["w_peak"] - r["idle"]) / stored_limit for r in truns]
                    deploy_uses = [None if r["deploy"] is None else (r["deploy"] - r["idle"]) / stored_limit for r in truns]
                    ctable.append([tag, config_name, f"{stored_limit:.0f}", relative(med(truns, "w_during")),
                                   relative(statistics.median(deploys)) if deploys else "", relative(med(truns, "w_peak")),
                                   f"{statistics.median(during_uses):.2f}", f"{statistics.median(peak_uses):.2f}",
                                   verdict(during_uses, deploy_uses, peak_uses), f"{statistics.median(tps('dev', r) for r in truns):.0f}"])
                ctitle = f"{model} K={k} T={t} per commit (stored runs of these settings; /S = (worker - base during) / S)"
                print(f"\n{ctitle}\n{aligned(cheader, ctable, 3)}", flush=True)
                with summary.open("a") as f:
                    f.write(f"## {ctitle}\n\n{markdown(cheader, ctable)}\n")

                # Breakdown of the model memory while running into the terms of the memory model, in S.
                bheader = ["config", "case/N", "payloads", "parsed", "repacked", "streams", "formula", "measured", "r = rest"]
                btable = []
                for v, config in variants:
                    runs = results.get(v)
                    if config is None or runs is None or not per_s_ok or b is None:
                        continue
                    choices = runs[0].get("choices") or []
                    name, _ = config
                    if choices:
                        cases = {(c["case"], c["streams"]) for c in choices}
                        case, n = next(iter(cases)) if len(cases) == 1 else (None, None)
                        a_est = statistics.median(c["stream_estimate"] for c in choices) / MIB
                    else:
                        case, n, a_est = None, None, None
                    measured = (med(runs, "w_during") - b) / S
                    if case is None:
                        btable.append([name, "?", "", "", "", "", "", f"{measured:.2f}", ""])
                        continue
                    repacked = k * t if case == "copy" else k
                    graphs = k * t if case == "copy" else k * n
                    streams = None if a_est is None else graphs * a_est / S
                    # The K operators of one model share its payload and parsed model.
                    formula = 2 + repacked + (streams or 0)
                    btable.append([name, f"{case}/{n}", "1", "1", f"{repacked}",
                                   f"{streams:.2f}" if streams is not None else f"{graphs} a (a unknown)",
                                   f"{formula:.2f}", f"{measured:.2f}", f"{measured - formula:.2f}" + ("*" if streams is None else "")])
                if btable:
                    btitle = (f"{model} K={k} T={t} breakdown of model memory while running, in S: "
                              f"one payload and one parsed model per model, "
                              f"repacked weights K*T (copy) or K (shared), streams graphs * a; r = measured - formula; "
                              f"* r includes the streams (a is only known from the MODEL_INFERENCE log line)")
                    print(f"\n{btitle}\n{aligned(bheader, btable, 2)}", flush=True)
                    with summary.open("a") as f:
                        f.write(f"## {btitle}\n\n{markdown(bheader, btable)}\n")

                for v, runs in results.items():
                    for i, r in enumerate(runs):
                        if "trace" in r:
                            (traces / f"{model}_{v.replace(' ', '_')}_k{k}_t{t}_{i}.json").write_text(
                                json.dumps({"trace": r["trace"], "markers": r["markers"], "first_output": r["first_output"]}))
                    r = runs[0]
                    if "trace" not in r:
                        continue
                    lines = [f"{model} K={k} T={t} {v}: worker RssAnon MiB, t = seconds since nes-repl started; peak {r['w_peak']:.1f} "
                             f"at {r['peak_at']:.3f} s ({peak_in(r)}), first output at {r['first_output']:.3f} s, during {r['w_during']:.1f}"]
                    for i, ph in enumerate(phases(r["trace"], r["markers"], r["first_output"])):
                        lines.append(f"{ph['begin']:>8.3f} - {ph['end']:>8.3f} s  {ph['at_start']:>8.1f} -> max {ph['max']:>8.1f}  "
                                     f"(+{ph['max'] - ph['at_start']:>7.1f})  {stage(ph['label']) if i else 'transfer':<14}  {ph['label']}")
                    (out / f"phases_{model}_k{k}_t{t}_{v.split()[-1]}.txt").write_text("\n".join(lines) + "\n")
    print(f"\nsummary: {summary}")


if __name__ == "__main__":
    main()
