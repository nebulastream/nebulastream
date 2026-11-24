# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=1e-6 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sklearn-titanic-logreg level=port stage=pre
# The fitted ColumnTransformer of the verbatim level in plain Python: SimpleImputer(median) + StandardScaler for the
# numbers, SimpleImputer(most_frequent) + OneHotEncoder(handle_unknown="ignore") for the categories. The fitted
# parameters are in generated/tabular_titanic_params.py (made by prepare.py).
import json

import numpy as np

from tabular_titanic_params import CATEGORICAL, NUMERIC


def pre(row):
    values = json.loads(row)
    features = []
    for name, median, mean, scale in NUMERIC:
        value = values.get(name)  # NES: get, not [] (`values[name] is None` is always False for a json.Value)
        x = median if value is None else float(value)
        features.append((x - mean) / scale)
    for name, most_frequent, categories in CATEGORICAL:
        value = values.get(name)  # NES: get, not [] (`values[name] is None` is always False for a json.Value)
        value = most_frequent if value is None else str(value)  # NES: str, as the categories (pclass is int)
        for category in categories:
            features.append(1.0 if value == category else 0.0)
    return np.array(features, dtype=np.float32).tobytes()
