"""The ML suite's titanic case in eKuiper (LF Edge, Go): the counterpart of ../flink/ml_flink.py, port level.

eKuiper runs Python functions in a portable plugin (plugin/): a separate Python process, one JSON request and reply over
an nng socket per row. The model runs in eKuiper's native onnx() function (onnxruntime, Go plugin), when it is installed.
Per shape, a rule on a small and a large file source (the case inputs repeated, whole multiples), nop sink, best of
--rounds. Time per row = (large - small) / (rows large - rows small), as e2e_bench.py and ml_flink.py.
Shapes:
- ident: SELECT ident(row): the cost of one Python call (the IPC round trip), the UDF does nothing
- pre:   SELECT titanic_pre(row)
- post:  SELECT titanic_post(probabilities)
- e2e:   SELECT titanic_post(onnx("titanic", titanic_pre(row)))
- model: SELECT onnx("titanic", features): the native model alone
- sql:   SELECT row: no function, the cost of eKuiper itself

Needs a running kuiperd (REST at --rest) whose portable.pythonBin is the venv with the eKuiper SDK, pynng and numpy.
Usage: python ekuiper_bench.py --experiment E183 --out OUT.jsonl --shapes ident,pre,post
"""
import argparse
import base64
import hashlib
import json
import os
import shutil
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
CASE = os.path.join(HERE, "..", "ml", "cases", "tabular_titanic")
SQL = {"ident": 'ident(row)', "pre": 'titanic_pre(row)', "post": 'titanic_post(probabilities)',
       "e2e": 'titanic_post(onnx("titanic", titanic_pre(row)))', "model": 'onnx("titanic", features)', "sql": 'row'}


def call(rest, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(rest + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            text = response.read().decode()
    except urllib.error.HTTPError as error:
        text = error.read().decode()
        if method != "DELETE":
            raise RuntimeError(f"{method} {path}: {error.code} {text}") from None
    try:
        return json.loads(text)
    except ValueError:
        return text


def install_plugin(rest, scratch):
    """Zip plugin/ with the titanic modules and the import paths, and install it (again)."""
    folder = os.path.join(scratch, "mlpy")
    shutil.rmtree(folder, ignore_errors=True)
    shutil.copytree(os.path.join(HERE, "plugin"), folder)
    for stage in ("pre", "post"):
        shutil.copy(os.path.join(CASE, f"port_{stage}.py"), os.path.join(folder, f"tabular_titanic_port_{stage}.py"))
    json.dump([os.path.join(REPO, "nes-python-udf", "benchmark", "ml", "generated")], open(os.path.join(folder, "paths.json"), "w"))
    archive = os.path.join(scratch, "mlpy.zip")
    with zipfile.ZipFile(archive, "w") as z:
        for root, _, files in os.walk(folder):
            for name in files:
                if "__pycache__" not in root:
                    path = os.path.join(root, name)
                    z.write(path, os.path.relpath(path, folder))
    # a reinstall kills the running plugin process, and eKuiper 2.4.5 then sometimes kills the new one too: install only
    # when the content changed
    digest = hashlib.sha256(b"".join(open(os.path.join(r, f), "rb").read() for r, _, fs in sorted(os.walk(folder))
                                     for f in sorted(fs) if "__pycache__" not in r)).hexdigest()
    marker = os.path.join(scratch, "mlpy.sha256")
    installed = any(p.get("name") == "mlpy" for p in call(rest, "GET", "/plugins/portables") or [])
    if installed and os.path.exists(marker) and open(marker).read() == digest:
        return
    if installed:
        call(rest, "DELETE", "/plugins/portables/mlpy")
        time.sleep(3)
    call(rest, "POST", "/plugins/portables", {"name": "mlpy", "file": "file://" + archive})
    open(marker, "w").write(digest)
    time.sleep(3)


def rows_of(shape):
    """One JSON object per input row: row (the passenger as JSON text), probabilities and features (lists of floats)."""
    pre = [json.loads(line)[0] for line in open(os.path.join(CASE, "inputs", "pre.jsonl"))]
    post = [list(struct.unpack("<2f", base64.b64decode(json.loads(line)[0]["b64"])))
            for line in open(os.path.join(CASE, "inputs", "post.jsonl"))]
    sys.path[:0] = [CASE, os.path.join(HERE, "..", "ml", "generated")]
    import port_pre
    features = [list(struct.unpack("<10f", port_pre.pre(row))) for row in pre]
    return [{"row": r, "probabilities": p, "features": f} for r, p, f in zip(pre, post, features)]


def status(rest, rule):
    return call(rest, "GET", f"/rules/{rule}/status")


def sink_count(state):
    return sum(v for k, v in state.items() if k.startswith("sink_") and k.endswith("_records_in_total"))


def run_rule(rest, name, shape, datasource, count, timeout):
    call(rest, "DELETE", f"/rules/{name}")
    call(rest, "DELETE", f"/streams/{name}")
    call(rest, "POST", "/streams", {"sql": f'CREATE STREAM {name} () WITH (TYPE="file", DATASOURCE="{datasource}", '
                                           f'CONF_KEY="bench", FORMAT="json")'})
    started = time.perf_counter()
    call(rest, "POST", "/rules", {"id": name, "sql": f"SELECT {SQL[shape]} AS r FROM {name}", "actions": [{"nop": {}}],
                                  # backpressure instead of dropping rows when a buffer is full (default: drop the oldest)
                                  "options": {"sendError": True, "disableBufferFullDiscard": True}})
    state = {}
    while time.perf_counter() - started < timeout:
        state = status(rest, name)
        # the file source stops the rule at the end of the file
        if isinstance(state, dict) and (sink_count(state) >= count or state.get("status") == "stopped"):
            break
        time.sleep(0.005)
    seconds = time.perf_counter() - started
    errors = {k: v for k, v in state.items() if k.endswith("exceptions_total") and v} if isinstance(state, dict) else state
    last = {k: v for k, v in state.items() if k.endswith("last_exception") and v} if isinstance(state, dict) else {}
    call(rest, "DELETE", f"/rules/{name}")
    call(rest, "DELETE", f"/streams/{name}")
    if not isinstance(state, dict) or sink_count(state) < count:
        raise RuntimeError(f"{name}: {sink_count(state) if isinstance(state, dict) else state} of {count} rows, {errors} {last}")
    return seconds, errors


def check(rest, scratch, rows, shapes):
    """The results of the rules on the inputs once, through a file sink."""
    out = os.path.join(scratch, "check_out.jsonl")
    results = {}
    for shape in shapes:
        if os.path.exists(out):
            os.remove(out)
        name = f"check_{shape}"
        call(rest, "DELETE", f"/rules/{name}")
        call(rest, "DELETE", f"/streams/{name}")
        call(rest, "POST", "/streams", {"sql": f'CREATE STREAM {name} () WITH (TYPE="file", DATASOURCE="small_check.jsonl", '
                                               f'CONF_KEY="bench", FORMAT="json")'})
        call(rest, "POST", "/rules", {"id": name, "sql": f"SELECT {SQL[shape]} AS r FROM {name}",
                                      "actions": [{"file": {"path": out, "fileType": "lines", "format": "json", "sendSingle": True}}],
                                      "options": {"disableBufferFullDiscard": True}})
        started = time.perf_counter()
        while time.perf_counter() - started < 60:
            state = status(rest, name)
            if sink_count(state) >= len(rows) or state.get("status") == "stopped":
                break
            time.sleep(0.05)
        time.sleep(1.5)
        call(rest, "DELETE", f"/rules/{name}")
        call(rest, "DELETE", f"/streams/{name}")
        results[shape] = [json.loads(line)["r"] for line in open(out)] if os.path.exists(out) else []
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rest", default="http://127.0.0.1:19081")
    parser.add_argument("--out", required=True)
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--shapes", default="sql,ident,pre,post")
    parser.add_argument("--large", type=int, default=34000, help="rows of the large source (rounded to whole multiples)")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--scratch", default="/dev/shm/ekuiper-bench")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--timeout", type=float, default=600)
    arguments = parser.parse_args()
    os.makedirs(arguments.scratch, exist_ok=True)
    rest = arguments.rest
    install_plugin(rest, arguments.scratch)
    call(rest, "PUT", "/metadata/sources/file/confKeys/bench", {"path": arguments.scratch, "fileType": "lines", "interval": 0,
                                                                  "sendInterval": 0})
    rows = rows_of("all")
    n = len(rows)
    large = max(4 * n, -(-arguments.large // n) * n)
    small = max(n, large // 4 // n * n)
    lines = [json.dumps(r) for r in rows]
    for size, count in (("small", small), ("large", large)):
        with open(os.path.join(arguments.scratch, f"{size}.jsonl"), "w") as file:
            for index in range(count):
                file.write(lines[index % n] + "\n")
    with open(os.path.join(arguments.scratch, "small_check.jsonl"), "w") as file:
        file.write("\n".join(lines) + "\n")
    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=HERE).stdout.strip()
    version = call(rest, "GET", "/")
    if arguments.check:
        print(json.dumps({"check": check(rest, arguments.scratch, rows, arguments.shapes.split(","))}))
        return
    for shape in arguments.shapes.split(","):
        times, errors = {}, {}
        for size, count in (("small", small), ("large", large)):
            for round_index in range(arguments.rounds):
                seconds, errors = run_rule(rest, f"b_{shape}_{size}", shape, f"{size}.jsonl", count, arguments.timeout)
                times[size] = min(times.get(size, seconds), seconds)
        record = {"experiment": arguments.experiment, "system": "ekuiper", "ekuiper": version.get("version"), "case": "tabular_titanic",
                  "shape": shape, "level": "port", "sql": SQL[shape], "commit": commit, "rounds": arguments.rounds,
                  "rows_small": small, "rows_large": large, "small_s": times["small"], "large_s": times["large"],
                  "ms_per_row": (times["large"] - times["small"]) * 1e3 / (large - small), "errors": errors}
        with open(arguments.out, "a") as sink:
            sink.write(json.dumps(record) + "\n")
        print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
