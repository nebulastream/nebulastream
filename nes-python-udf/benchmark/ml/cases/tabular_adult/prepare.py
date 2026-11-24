# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the tabular_adult case: trains the scikit-learn pipeline, exports the classifier, writes the parameter module,
the inputs and the end-to-end expectations.

Run: source ../../env.sh && ${ML_PYTHON% python} --with pandas==2.3.3 --with hummingbird-ml==0.4.11 python prepare.py
(pandas and hummingbird-ml are not in env.sh; pandas 3 breaks fetch_openml's ARFF parser of scikit-learn 1.9.1.)
- Pipeline: ColumnTransformer with OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
  encoded_missing_value=-1) for the 8 categorical columns and the 6 numeric columns passed through;
  HistGradientBoostingClassifier(random_state=0). Trained on OpenML "adult" version 2 (train_test_split(test_size=0.2,
  random_state=0)). A missing category is encoded as -1 like an unknown one, so the model input has no NaN for a
  missing category (hummingbird's trees do not follow HistGradientBoosting's missing-value branches, see below).
- $ML_MODELS/tabular_adult/pipeline.joblib: the fitted pipeline; the verbatim UDFs load it.
- $ML_MODELS/tabular_adult/model.onnx: the classifier only, one float32 input [1, 14] and one float32 output [1, 2]
  (predict_proba). skl2onnx 1.20 cannot convert HistGradientBoostingClassifier of scikit-learn 1.9.1 (TypeError in
  make_attribute: a bool in an ints attribute), and OpenVINO does not support the ai.onnx.ml.TreeEnsembleClassifier that
  skl2onnx makes for tree models. So hummingbird-ml compiles the trees to tensor operators (backend "torch", tree
  implementation chosen by hummingbird), and torch.onnx.export (dynamo=False) exports the probabilities only.
  Hummingbird takes only integer class labels: it converts a copy whose classes_ are [0, 1] (same order as
  ["<=50K", ">50K"]).
- generated/tabular_adult_params.py: the fitted categories of the OrdinalEncoder.
- inputs/post.jsonl: the ONNX output on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: Pipeline.predict_proba per input, and pre + ONNX + verbatim post.
- Prints the largest difference between the port and the verbatim UDFs (in CPython).
"""

import copy
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import joblib  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import torch  # noqa: E402
from sklearn.compose import ColumnTransformer  # noqa: E402
from sklearn.datasets import fetch_openml  # noqa: E402
from sklearn.ensemble import HistGradientBoostingClassifier  # noqa: E402
from sklearn.model_selection import train_test_split  # noqa: E402
from sklearn.pipeline import Pipeline  # noqa: E402
from sklearn.preprocessing import OrdinalEncoder  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
NAME = "tabular_adult"
CATEGORICAL = ["workclass", "education", "marital-status", "occupation", "relationship", "race", "sex", "native-country"]
NUMERIC = ["age", "fnlwgt", "education-num", "capital-gain", "capital-loss", "hours-per-week"]
COLUMNS = ["age", "workclass", "fnlwgt", "education", "education-num", "marital-status", "occupation", "relationship",
           "race", "sex", "capital-gain", "capital-loss", "hours-per-week", "native-country"]
TEST_ROWS = 12
CHECK_ROWS = 2000
EDGE_ROWS = [
    # missing categories (as in the data: workclass and occupation unknown)
    {"age": 52, "workclass": None, "fnlwgt": 190000, "education": "Bachelors", "education-num": 13,
     "marital-status": "Married-civ-spouse", "occupation": None, "relationship": "Husband", "race": "White",
     "sex": "Male", "capital-gain": 0, "capital-loss": 0, "hours-per-week": 45, "native-country": None},
    # unseen categories
    {"age": 41, "workclass": "Space-agency", "fnlwgt": 120000, "education": "Doctorate", "education-num": 16,
     "marital-status": "Married-civ-spouse", "occupation": "Astronaut", "relationship": "Wife", "race": "White",
     "sex": "Female", "capital-gain": 0, "capital-loss": 0, "hours-per-week": 50, "native-country": "Atlantis"},
    # extreme numbers
    {"age": 120, "workclass": "Private", "fnlwgt": 10**9, "education": "HS-grad", "education-num": 9,
     "marital-status": "Never-married", "occupation": "Sales", "relationship": "Own-child", "race": "Black",
     "sex": "Male", "capital-gain": 10**8, "capital-loss": 0, "hours-per-week": 168, "native-country": "Mexico"},
    {"age": 0, "workclass": "Never-worked", "fnlwgt": 0, "education": "Preschool", "education-num": 0,
     "marital-status": "Never-married", "occupation": "Other-service", "relationship": "Own-child",
     "race": "Other", "sex": "Female", "capital-gain": 0, "capital-loss": 5000, "hours-per-week": 0,
     "native-country": "Peru"},
    # missing number (the training data has none; the model input gets NaN)
    {"age": None, "workclass": "Self-emp-inc", "fnlwgt": 200000, "education": "Masters", "education-num": 14,
     "marital-status": "Married-civ-spouse", "occupation": "Exec-managerial", "relationship": "Husband",
     "race": "Asian-Pac-Islander", "sex": "Male", "capital-gain": 15024, "capital-loss": 0, "hours-per-week": 60,
     "native-country": "India"},
]


class Probabilities(torch.nn.Module):
    """Hummingbird's model returns (label, probabilities); NES takes one output tensor."""

    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return self.model(x)[1]


def build_pipeline():
    preprocessor = ColumnTransformer(
        transformers=[("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
                                             encoded_missing_value=-1), CATEGORICAL)],
        remainder="passthrough")
    return Pipeline(steps=[("preprocessor", preprocessor), ("classifier", HistGradientBoostingClassifier(random_state=0))])


def export_classifier(classifier, example, path):
    import hummingbird.ml
    integer_labels = copy.deepcopy(classifier)
    integer_labels.classes_ = np.arange(len(classifier.classes_))
    converted = hummingbird.ml.convert(integer_labels, "torch", example)
    model = Probabilities(converted.model).eval()
    torch.onnx.export(model, (torch.from_numpy(example),), path, input_names=["x"], output_names=["probabilities"],
                      opset_version=17, dynamo=False)


def write_params(preprocessor):
    encoder = preprocessor.named_transformers_["cat"]
    path = os.path.join(mlprep.ML, "generated", NAME + "_params.py")
    with open(path, "w", encoding="utf-8") as file:
        file.write("# Generated by cases/tabular_adult/prepare.py from the fitted ColumnTransformer.\n")
        file.write("# (column, {category: OrdinalEncoder code}); an unknown or missing category is -1.\nCATEGORICAL = [\n")
        for name, categories in zip(CATEGORICAL, encoder.categories_):
            # The fitted categories end with NaN if the column has missing values; OrdinalEncoder gives those -1.
            codes = {category: index for index, category in enumerate(categories) if isinstance(category, str)}
            file.write(f"    ({name!r}, {codes!r}),\n")
        file.write(f"]\n# Passed through, after the categorical columns.\nNUMERIC = {NUMERIC!r}\n")


def json_row(frame_row):
    row = {}
    for column in COLUMNS:
        value = frame_row[column]
        row[column] = None if pd.isna(value) else int(value) if column in NUMERIC else str(value)
    return row


def main():
    X, y = fetch_openml("adult", version=2, as_frame=True, return_X_y=True, data_home=mlprep.model_dir(NAME))
    X_train, X_test, y_train, y_test = train_test_split(X[COLUMNS], y, test_size=0.2, random_state=0)
    pipeline = build_pipeline().fit(X_train, y_train)
    print(f"test accuracy {pipeline.score(X_test, y_test):.4f}, classes {list(pipeline.classes_)}")
    joblib.dump(pipeline, os.path.join(mlprep.model_dir(NAME), "pipeline.joblib"))
    preprocessor, classifier = pipeline.named_steps["preprocessor"], pipeline.named_steps["classifier"]
    write_params(preprocessor)

    features = len(preprocessor.get_feature_names_out())
    transformed = preprocessor.transform(X_test.iloc[:CHECK_ROWS]).astype(np.float32)
    onnx_path = os.path.join(mlprep.model_dir(NAME), "model.onnx")
    export_classifier(classifier, transformed[:1], onnx_path)
    session = mlprep.onnx_session(onnx_path)
    onnx_proba = np.vstack([np.frombuffer(mlprep.run_onnx(session, row.tobytes(), (1, features)), dtype=np.float32)
                            for row in transformed])
    print(f"onnxruntime vs classifier.predict_proba on {len(transformed)} test rows: max abs diff "
          f"{np.abs(onnx_proba - classifier.predict_proba(transformed)).max():.3g}")

    rows = [json_row(X_test.iloc[i]) for i in range(TEST_ROWS)] + EDGE_ROWS
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), [[json.dumps(row)] for row in rows])

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    post_rows, expected, pre_diff, post_diff, label_mismatches = [], [], 0.0, 0.0, 0
    for i, row in enumerate(rows):
        text = json.dumps(row)
        tensor = verbatim_pre.pre(text)
        proba = mlprep.run_onnx(session, tensor, (1, features))
        post_rows.append([mlprep.b64(proba)])
        result = json.loads(verbatim_post.post(proba))
        frame = pd.DataFrame([row], dtype=object)  # as in verbatim_pre
        if i < TEST_ROWS:  # the JSON row gives what the dataset row gives
            assert np.array_equal(pipeline.predict_proba(frame), pipeline.predict_proba(X_test.iloc[[i]]))
        reference = pipeline.predict_proba(frame)[0]
        predicted = pipeline.predict(frame)[0]
        piped = {"label": str(predicted), "probability": float(reference[list(pipeline.classes_).index(predicted)])}
        agrees = result["label"] == piped["label"] and abs(result["probability"] - piped["probability"]) < 1e-5
        expected.append({"input": row, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        a = np.frombuffer(tensor, dtype=np.float32)
        b = np.frombuffer(port_pre.pre(text), dtype=np.float32)
        same_nan = a.shape == b.shape and np.array_equal(np.isnan(a), np.isnan(b))
        pre_diff = max(pre_diff, float(np.nanmax(np.abs(a - b))) if same_nan else float("inf"))
        ported = json.loads(port_post.post(proba))
        label_mismatches += ported["label"] != result["label"]
        post_diff = max(post_diff, abs(ported["probability"] - result["probability"]))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}")
    for e in expected:
        if not e["agrees"]:
            print("  differs:", e["input"], e["pipeline"], e["pre_onnx_post"])
    print(f"port vs verbatim: pre max abs diff {pre_diff:.3g}; post probability max abs diff {post_diff:.3g}, "
          f"label mismatches {label_mismatches}")


if __name__ == "__main__":
    main()
