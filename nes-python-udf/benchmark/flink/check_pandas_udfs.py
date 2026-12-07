"""Compares the vectorized UDFBench UDFs (StreamUDFBench/udfbench_pandas.py) with the originals (udfbench_scalar.py) row by row on the
tiny data, in batches of --batch rows. Run with a Python that has pandas, e.g. the PyFlink venv."""
import argparse
import csv
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "../../../nes-systests/udf/pyudfs")))
import pandas as pd  # noqa: E402
import StreamUDFBench.udfbench_pandas as vectorized  # noqa: E402
import StreamUDFBench.udfbench_scalar as scalar  # noqa: E402

CASES = {"lowerize": 1, "extractyear": 4, "extractmonth": 4, "extractday": 4}  # column of artifacts
parser = argparse.ArgumentParser()
parser.add_argument("--batch", type=int, default=1000)
arguments = parser.parse_args()
rows = list(csv.reader(open("/dev/shm/streamudfbench-data/large/streamudfbench/tiny/artifacts_15M.csv", newline=""), delimiter="\t",
                       quoting=csv.QUOTE_NONE))
failed = 0
for name, column in CASES.items():
    values = [row[column] for row in rows]  # NES reads an empty VARSIZED field as NULL
    expected = [getattr(scalar, name)(v if v != "" else None) for v in values]
    got = []
    for start in range(0, len(values), arguments.batch):
        series = pd.Series([v if v != "" else None for v in values[start:start + arguments.batch]], dtype="str")
        got.extend(None if v is None or v != v else v for v in getattr(vectorized, name)(series).tolist())
    differing = [(v, e, g) for v, e, g in zip(values, expected, got) if e != g]
    failed += len(differing)
    print(f"{name:13} rows {len(values)} differing {len(differing)} {differing[:3]}")
sys.exit(1 if failed else 0)
