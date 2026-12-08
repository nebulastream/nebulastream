"""E181: time per row of the model alone (OpenVINO 2025.3, one inference thread, the hints of NES) on the inputs that the port
pre UDFs make from the case inputs, so that the e2e time splits into pre, model, post and the rest. Rows cycled for about
--seconds, best of 3. Run: source ../ml/env.sh; taskset -c 8-15 /data-ssd/lukas/flink-ml/venv/bin/python results/E181/model_only.py CASE_DIR..."""
import argparse, json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
import ml_flink

parser = argparse.ArgumentParser()
parser.add_argument("--seconds", type=float, default=3.0)
parser.add_argument("--out", required=True)
parser.add_argument("cases", nargs="+")
arguments = parser.parse_args()
for directory in arguments.cases:
    case = ml_flink.load_case(directory, "/dev/shm/flink-ml", "e2e")
    rows, _, _ = ml_flink.usable_rows(case)
    function = ml_flink.make_function(case)
    function.open(None)
    tensors = []
    for row in rows:
        row = ml_flink.direct_row(case, row)
        if case["spec"]:
            values = {}
            for tensor in case["spec"]["inputs"]:
                args = [row[int(a[1:])] if a.startswith("$") else values[a] for a in tensor["args"]]
                values[tensor["name"]] = getattr(function.pre, tensor["function"])(*args)
            tensors.append([values[t["name"]] for t in case["spec"]["inputs"]])
        else:
            tensors.append([function.pre_entry(*row)])
    for t in tensors:
        function.infer(t)  # warm-up
    best = None
    for _ in range(3):
        count, started = 0, time.perf_counter()
        while time.perf_counter() - started < arguments.seconds:
            function.infer(tensors[count % len(tensors)])
            count += 1
        per_row = (time.perf_counter() - started) / count
        best = per_row if best is None else min(best, per_row)
    record = {"case": case["name"], "model_ms_per_row": best * 1e3, "rows_input": len(rows), "inferences": count, "seconds": arguments.seconds}
    print(json.dumps(record), flush=True)
    open(arguments.out, "a").write(json.dumps(record) + "\n")
