# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sklearn-adult-hgb level=verbatim stage=pre
# Source: scikit-learn's ColumnTransformer and OrdinalEncoder (https://scikit-learn.org/stable/modules/compose.html#column-transformer,
#   https://scikit-learn.org/stable/modules/generated/sklearn.preprocessing.OrdinalEncoder.html) in a Pipeline with
#   HistGradientBoostingClassifier, and scikit-learn's model persistence (https://scikit-learn.org/stable/model_persistence.html):
#   joblib.load of the fitted pipeline (prepare.py dumps it). The UDF runs the fitted preprocessor; MODEL_INFERENCE runs
#   the classifier.
# Wrapper: the input row is one JSON object of the raw columns (null for a missing value); the result is the transformed
# row as float32 bytes.
import json
import os

import joblib
import numpy as np
import pandas as pd

pipeline = joblib.load(os.path.join(os.environ.get("ML_MODELS", "/data-ssd/lukas/nes-ml-models"), "tabular_adult/pipeline.joblib"))
preprocessor = pipeline.named_steps["preprocessor"]


def pre(row):
    # Wrapper: one row. dtype=object: in a one-row frame a column of only null would become float64, and OrdinalEncoder
    # fails on a float column (TypeError in isnan); in object columns None is a missing value.
    X = pd.DataFrame([json.loads(row)], dtype=object)
    return preprocessor.transform(X).astype(np.float32).tobytes()  # Wrapper: one float32 tensor
