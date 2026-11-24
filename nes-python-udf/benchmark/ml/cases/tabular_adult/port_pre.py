# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sklearn-adult-hgb level=port stage=pre
# The fitted ColumnTransformer of the verbatim level in plain Python: OrdinalEncoder codes for the categorical columns
# (-1 for an unknown or missing category), then the numeric columns passed through (NaN if missing). The fitted
# categories are in generated/tabular_adult_params.py (made by prepare.py).
import json

import numpy as np

from tabular_adult_params import CATEGORICAL, NUMERIC


def pre(row):
    values = json.loads(row)
    features = []
    for name, codes in CATEGORICAL:
        features.append(float(codes.get(str(values[name]), -1)))  # NES: str() (Dict[str, int].get takes no json.Value)
    for name in NUMERIC:
        value = values.get(name)  # NES: get, not [] (`values[name] is None` is always False for a json.Value)
        features.append(float("nan") if value is None else float(value))
    return np.array(features, dtype=np.float32).tobytes()
