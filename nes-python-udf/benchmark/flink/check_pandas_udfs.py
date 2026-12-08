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

# The numeric UDFs on the charges table (all 448 rows are EUR with positive amounts), plus rows with the odd cases of the originals.
charges = list(csv.reader(open("/dev/shm/streamudfbench-data/large/streamudfbench/tiny/artifact_charges_32K.csv", newline=""), delimiter="\t",
                          quoting=csv.QUOTE_NONE))
odd = [["x", "0", "EUR"], ["x", "-3.5", "USD"], ["x", "", "EUR"], ["x", "12.5", ""], ["x", "7", "XYZ"], ["x", "99.1", "$"], ["x", "1e300", "INR"]]
amounts = [None if row[1] == "" else float(row[1]) for row in charges + odd]
currencies = [None if row[2] == "" else row[2] for row in charges + odd]
for name, columns in (("log_10", (amounts,)), ("converttoeuro", (amounts, currencies))):
    expected = [getattr(scalar, name)(*values) for values in zip(*columns)]
    got = []
    for start in range(0, len(amounts), arguments.batch):
        series = [pd.Series(column[start:start + arguments.batch], dtype="float64" if column is amounts else "str") for column in columns]
        got.extend(None if v is None or (isinstance(v, float) and v != v) else v for v in getattr(vectorized, name)(*series).tolist())
    differing = [(c, e, g) for c, e, g in zip(zip(*columns), expected, got)
                 if not (e == g or (e is not None and g is not None and abs(e - g) <= 1e-12 * max(1.0, abs(e))))]
    failed += len(differing)
    print(f"{name:13} rows {len(amounts)} (7 odd) differing {len(differing)} {differing[:4]}")
sys.exit(1 if failed else 0)
