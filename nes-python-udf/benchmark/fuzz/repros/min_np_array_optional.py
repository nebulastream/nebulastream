# codon-fuzz: entry=udf args=VARSIZED returns=FLOAT64
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["1.5"], ["-2"]]
# np.array of a list with an Optional[float] (a nullable UDF argument) makes an array of Optional values, and every operation on it
# is a compile error: "cannot coerce types 'float' and 'Optional[float]'". NumPy makes a float array when no value is None.
# Known limit, not to be fixed: declare the argument NOT NULL, return early for None, or write float(value) (FINDINGS.md, E151 to E153).
# Found by PythonUdfLogisticScoreLarge.test (its arguments were not declared NOT NULL), E153; Codon fork 9309bed.
import numpy as np


def udf(text: str) -> float:
    value = float(text) if text else None
    return float(np.sum(np.array([value, 1.0]) * np.array([2.0, 3.0])))
