# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-6 atol=1e-7
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sklearn-adult-hgb level=verbatim stage=post
# Source: scikit-learn's classifier conventions (https://scikit-learn.org/stable/glossary.html#term-predict_proba):
#   predict_proba columns follow clf.classes_; predict(X) == classes_[argmax(predict_proba(X))]
# with the fitted pipeline of prepare.py (joblib.load); classes_ are "<=50K" and ">50K".
# Wrapper: predict_proba's row arrives as float32 bytes; the result is {"label", "probability"} as JSON.
import json
import os

import joblib
import numpy as np

pipeline = joblib.load(os.path.join(os.environ.get("ML_MODELS", "/data-ssd/lukas/nes-ml-models"), "tabular_adult/pipeline.joblib"))


def post(data):
    proba = np.frombuffer(data, dtype=np.float32).reshape(1, -1)  # Wrapper
    index = proba.argmax(axis=1)[0]
    return json.dumps({"label": str(pipeline.classes_[index]), "probability": float(proba[0, index])})  # Wrapper
