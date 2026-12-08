"""Prints the executable of the process that runs a PyFlink UDF, per execution mode and UDF type: java = inside the TaskManager JVM
(PEMJA), python = a Beam worker. Shows that Pandas UDFs run in process mode also when thread mode is set.
Run: /data-ssd/lukas/flink-baseline/venv/bin/python -I where_udf_runs.py"""
import os
import sys

from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.udf import udf


@udf(result_type=DataTypes.STRING())
def where_row(x):
    return os.readlink("/proc/self/exe")


@udf(result_type=DataTypes.STRING(), func_type="pandas")
def where_pandas(x):
    import pandas as pd
    return pd.Series([os.readlink("/proc/self/exe")] * len(x))


import site
os.environ["PYTHONPATH"] = os.pathsep.join(site.getsitepackages())
for mode in ("thread", "process"):
    for function in (where_row, where_pandas):
        environment = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
        config = environment.get_config()
        config.set("parallelism.default", "1")
        config.set("python.execution-mode", mode)
        config.set("python.executable", sys.executable)
        environment.create_temporary_function("f", function)
        rows = list(environment.execute_sql("SELECT f(x) FROM (VALUES (1), (2)) AS t(x)").collect())
        print(mode, function._func_type if hasattr(function, "_func_type") else "", rows[0][0], flush=True)
