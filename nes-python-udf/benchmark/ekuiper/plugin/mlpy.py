"""eKuiper portable plugin (Python) of the UDF benchmarks: the ML suite's port UDFs as eKuiper functions.

eKuiper calls a Python function once per row: the Go process sends the arguments as JSON over an nng REQ/REP socket and
waits for the JSON reply (sdk/python/ekuiper/runtime/function.py). Bytes do not pass through JSON, so a tensor goes as a
list of numbers; this is also the form eKuiper's onnx() function takes and returns.
paths.json (written by ../ekuiper_bench.py) holds the import paths of the cases."""
import json
import os
import sys
from typing import Any, List

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = json.load(open(os.path.join(HERE, "paths.json")))

import numpy as np  # noqa: E402
from ekuiper import Context, Function, PluginConfig, plugin  # noqa: E402


class Call(Function):
    def __init__(self, function):
        self.function = function

    def validate(self, args: List[Any]):
        return ""

    def exec(self, args: List[Any], ctx: Context):
        return self.function(*args)

    def is_aggregate(self):
        return False


def titanic_pre(row):
    import tabular_titanic_port_pre
    return np.frombuffer(tabular_titanic_port_pre.pre(row), dtype=np.float32).tolist()


def titanic_post(probabilities):
    import tabular_titanic_port_post
    # onnx() returns the list of the model outputs; the post takes the bytes of the first one
    data = probabilities[0] if probabilities and isinstance(probabilities[0], list) else probabilities
    return tabular_titanic_port_post.post(np.asarray(data, dtype=np.float32).tobytes())


FUNCTIONS = {"ident": lambda value: value, "titanic_pre": titanic_pre, "titanic_post": titanic_post}

if __name__ == "__main__":
    plugin.start(PluginConfig("mlpy", {}, {}, {name: (lambda f=f: Call(f)) for name, f in FUNCTIONS.items()}))
