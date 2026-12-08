"""The PyFlink UDF of the ML suite (ml_flink.py): the pre or post UDF of a case, or pre + model + post in one UDF.

Flink has no MODEL_INFERENCE, so in the e2e shape the UDF runs the model itself, with OpenVINO 2025.3 and the hints of NES's
OpenVinoRuntimeBackend (CPU, ACCURACY, LATENCY, no CPU pinning) on one inference thread (NES: THREADING=SEQ), so that the model costs the same in both systems.
Arguments of kind BYTES come as base64 text and are decoded here (NES decodes them with FROM_BASE64 in the query).
"""
import base64
import importlib
import json
import sys
import time

import numpy as np
from pyflink.table.udf import ScalarFunction

TYPES = {"f32": np.float32, "f64": np.float64, "f16": np.float16, "i64": np.int64, "i32": np.int32, "i8": np.int8, "u8": np.uint8,
         "boolean": np.bool_}


class MlFunction(ScalarFunction):
    def __init__(self, case):
        """case: name, shape (pre, post, e2e), the argument kinds, import paths, module names, model path and model.json."""
        self.case = case

    def open(self, function_context):
        sys.path[:0] = [p for p in self.case["import_paths"] if p not in sys.path]
        self.pre = importlib.import_module(self.case["pre_module"])
        self.post = importlib.import_module(self.case["post_module"])
        self.pre_entry = getattr(self.pre, self.case["pre_entry"])
        self.post_entry = getattr(self.post, self.case["post_entry"])
        self.decode = [kind == "BYTES" for kind in self.case["args"]]
        # --profile: nanoseconds in pre, model and post of the e2e shape, written by close() to profile_path
        self.profile = self.case.get("profile_path")
        self.stage_ns = {"pre": 0, "model": 0, "post": 0}
        self.calls = 0
        if self.case["shape"] == "e2e":
            import openvino as ov
            core = ov.Core()
            # NES builds OpenVINO with THREADING=SEQ (vcpkg-registry/ports/openvino), so an inference runs on one thread; the
            # wheel uses TBB and all CPUs. One inference thread here (E181: without it, the text models ran 3x faster than in NES).
            self.model = core.compile_model(self.case["model"], "CPU", {"EXECUTION_MODE_HINT": "ACCURACY", "PERFORMANCE_HINT": "LATENCY",
                                                                       "ENABLE_CPU_PINNING": False, "INFERENCE_NUM_THREADS": 1})
            self.request = self.model.create_infer_request()
            self.inputs = [(port.get_any_name(), TYPES[port.get_element_type().get_type_name()], port.get_partial_shape())
                           for port in self.model.inputs]

    def feed(self, tensors):
        """The model inputs from the tensors' bytes, in the order of the model's inputs (as NES: the shape from the model, a
        dynamic dimension from the size)."""
        feed = {}
        for (name, kind, shape), data in zip(self.inputs, tensors):
            array = np.frombuffer(data, dtype=kind)
            dims = [d.get_length() if d.is_static else None for d in shape]
            if len(dims) >= 2 and dims[0] is None:
                dims[0] = 1
            known = int(np.prod([d for d in dims if d is not None]))
            feed[name] = array.reshape([array.size // known if d is None else d for d in dims])
        return feed

    def infer(self, tensors):
        results = self.request.infer(self.feed(tensors))
        return {port.get_any_name(): np.ascontiguousarray(value).tobytes() for port, value in results.items()}

    def eval(self, *row):
        row = [base64.b64decode(value) if decode else value for value, decode in zip(row, self.decode)]
        shape = self.case["shape"]
        if shape == "pre":
            return self.pre_entry(*row)
        if shape == "post":
            return self.post_entry(*row)
        spec = self.case["spec"]
        t0 = time.perf_counter_ns()
        if spec:
            values = {}
            for tensor in spec["inputs"]:
                arguments = [row[int(a[1:])] if a.startswith("$") else values[a] for a in tensor["args"]]
                values[tensor["name"]] = getattr(self.pre, tensor["function"])(*arguments)
            t1 = time.perf_counter_ns()
            values.update(self.infer([values[t["name"]] for t in spec["inputs"]]))
            t2 = time.perf_counter_ns()
            arguments = [row[int(a[1:])] if a.startswith("$") else values[a] for a in spec["post"]["args"]]
            result = self.post_entry(*arguments)
        else:
            features = self.pre_entry(*row)
            t1 = time.perf_counter_ns()
            output = next(iter(self.infer([features]).values()))
            t2 = time.perf_counter_ns()
            # the post takes the first fields of the pre's row (e.g. width and height) and then the model output, as in e2e_bench.py
            result = self.post_entry(*row[:self.case["post_extra"]], output)
        if self.profile:
            t3 = time.perf_counter_ns()
            self.stage_ns["pre"] += t1 - t0
            self.stage_ns["model"] += t2 - t1
            self.stage_ns["post"] += t3 - t2
            self.calls += 1
        return result

    def close(self):
        if self.profile:
            with open(self.profile, "w") as file:
                json.dump({"calls": self.calls, "stage_ns": self.stage_ns}, file)
