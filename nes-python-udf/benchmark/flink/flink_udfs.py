"""The UDFBench scalar UDFs as PyFlink scalar functions: the same unchanged UDFBench files that NES runs for IN_PROCESS and
OUT_OF_PROCESS (nes-systests/udf/pyudfs/StreamUDFBench/udfbench_scalar.py), loaded in the Python worker by name."""
from pyflink.table.udf import ScalarFunction


class UdfBenchFunction(ScalarFunction):
    def __init__(self, name):
        self.name = name
        self.function = None

    def open(self, function_context):
        import StreamUDFBench.udfbench_scalar as scalar
        self.function = getattr(scalar, self.name)

    def eval(self, *args):
        return self.function(*args)


class UdfBenchPandasFunction(ScalarFunction):
    """A vectorized UDFBench UDF (StreamUDFBench/udfbench_pandas.py) for a Pandas UDF of PyFlink: a pandas.Series per argument."""

    def __init__(self, name):
        self.name = name
        self.function = None

    def open(self, function_context):
        import StreamUDFBench.udfbench_pandas as vectorized
        self.function = getattr(vectorized, self.name)

    def eval(self, *args):
        return self.function(*args)
