# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the tabular_titanic case: trains the scikit-learn pipeline, exports the classifier, writes the parameter module,
the inputs and the end-to-end expectations.

Run: source ../../env.sh && ${ML_PYTHON% python} --with pandas==2.3.3 python prepare.py
(pandas is not in env.sh; pandas 3 breaks fetch_openml's ARFF parser of scikit-learn 1.9.1, so pandas 2.3.3.)
- Pipeline as in scikit-learn's example "Column Transformer with Mixed Types": age, fare -> SimpleImputer(median) +
  StandardScaler; embarked, sex, pclass -> SimpleImputer(most_frequent) + OneHotEncoder(handle_unknown="ignore");
  LogisticRegression. Trained on the Titanic data of OpenML (train_test_split(test_size=0.2, random_state=0)).
- $ML_MODELS/tabular_titanic/pipeline.joblib: the fitted pipeline; the verbatim UDFs load it.
- $ML_MODELS/tabular_titanic/model.onnx: the classifier only, one float32 input [1, 10] (the transformed row) and one
  float32 output [1, 2] (predict_proba). skl2onnx makes ai.onnx.ml.LinearClassifier, which OpenVINO does not support, so
  the graph is built here from standard operators: Gemm with the columns [0, coef] and [0, intercept], then Softmax
  (softmax([0, z]) = [1 - sigmoid(z), sigmoid(z)], which is predict_proba of a binary LogisticRegression).
- generated/tabular_titanic_params.py: the fitted parameters (medians, means, scales, most frequent values, categories).
- inputs/post.jsonl: the ONNX output on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: Pipeline.predict_proba per input, and pre + ONNX + verbatim post.
- Prints the largest difference between the port and the verbatim UDFs (in CPython).
"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import joblib  # noqa: E402
import numpy as np  # noqa: E402
import onnx  # noqa: E402
import pandas as pd  # noqa: E402
from onnx import TensorProto, helper  # noqa: E402
from sklearn.compose import ColumnTransformer  # noqa: E402
from sklearn.datasets import fetch_openml  # noqa: E402
from sklearn.impute import SimpleImputer  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.model_selection import train_test_split  # noqa: E402
from sklearn.pipeline import Pipeline  # noqa: E402
from sklearn.preprocessing import OneHotEncoder, StandardScaler  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
NAME = "tabular_titanic"
NUMERIC = ["age", "fare"]
CATEGORICAL = ["embarked", "sex", "pclass"]
COLUMNS = ["pclass", "sex", "age", "fare", "embarked"]
LABELS = {"0": "died", "1": "survived"}
TEST_ROWS = 12
EDGE_ROWS = [
    {"pclass": 3, "sex": "male", "age": None, "fare": 8.05, "embarked": None},  # missing age and port
    {"pclass": 1, "sex": "female", "age": 38.0, "fare": None, "embarked": "C"},  # missing fare
    {"pclass": 4, "sex": "other", "age": 30.0, "fare": 20.0, "embarked": "X"},  # unseen categories
    {"pclass": 2, "sex": "female", "age": 120.0, "fare": 1.0e6, "embarked": "Q"},  # extreme numbers
    {"pclass": 3, "sex": "male", "age": -5.0, "fare": 0.0, "embarked": "S"},  # negative age, zero fare
]


def build_pipeline():
    numeric_transformer = Pipeline(steps=[("imputer", SimpleImputer(strategy="median")), ("scaler", StandardScaler())])
    categorical_transformer = Pipeline(steps=[("imputer", SimpleImputer(strategy="most_frequent")),
                                              ("encoder", OneHotEncoder(handle_unknown="ignore"))])
    preprocessor = ColumnTransformer(transformers=[("num", numeric_transformer, NUMERIC),
                                                   ("cat", categorical_transformer, CATEGORICAL)])
    return Pipeline(steps=[("preprocessor", preprocessor), ("classifier", LogisticRegression())])


def export_classifier(classifier, features, path):
    weights = np.zeros((features, 2), dtype=np.float32)
    weights[:, 1] = classifier.coef_[0]
    bias = np.array([0.0, classifier.intercept_[0]], dtype=np.float32)
    graph = helper.make_graph(
        [helper.make_node("Gemm", ["x", "weights", "bias"], ["logits"]),
         helper.make_node("Softmax", ["logits"], ["probabilities"], axis=-1)],
        "logistic_regression",
        [helper.make_tensor_value_info("x", TensorProto.FLOAT, [1, features])],
        [helper.make_tensor_value_info("probabilities", TensorProto.FLOAT, [1, 2])],
        [onnx.numpy_helper.from_array(weights, "weights"), onnx.numpy_helper.from_array(bias, "bias")])
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    onnx.checker.check_model(model)
    onnx.save(model, path)


def write_params(preprocessor):
    numeric = preprocessor.named_transformers_["num"]
    categorical = preprocessor.named_transformers_["cat"]
    imputer, scaler = numeric.named_steps["imputer"], numeric.named_steps["scaler"]
    most_frequent = categorical.named_steps["imputer"].statistics_
    categories = categorical.named_steps["encoder"].categories_
    path = os.path.join(mlprep.ML, "generated", NAME + "_params.py")
    with open(path, "w", encoding="utf-8") as file:
        file.write("# Generated by cases/tabular_titanic/prepare.py from the fitted ColumnTransformer.\n")
        file.write("# (column, SimpleImputer median, StandardScaler mean, StandardScaler scale)\nNUMERIC = [\n")
        for i, name in enumerate(NUMERIC):
            file.write(f"    ({name!r}, {float(imputer.statistics_[i])!r}, {float(scaler.mean_[i])!r}, {float(scaler.scale_[i])!r}),\n")
        # NES: the values as str (pclass is int): Codon needs one element type in the list of the three columns.
        file.write("]\n# (column, SimpleImputer most frequent value, OneHotEncoder categories), as str\nCATEGORICAL = [\n")
        for i, name in enumerate(CATEGORICAL):
            values = [str(value) for value in categories[i]]
            file.write(f"    ({name!r}, {str(most_frequent[i])!r}, {values!r}),\n")
        file.write("]\n")


def json_row(frame_row):
    row = {}
    for column in COLUMNS:
        value = frame_row[column]
        if pd.isna(value):
            row[column] = None
        elif column == "pclass":
            row[column] = int(value)
        elif column in NUMERIC:
            row[column] = float(value)
        else:
            row[column] = str(value)
    return row


def main():
    X, y = fetch_openml("titanic", version=1, as_frame=True, return_X_y=True, data_home=mlprep.model_dir(NAME))
    X_train, X_test, y_train, y_test = train_test_split(X[COLUMNS], y, test_size=0.2, random_state=0)
    pipeline = build_pipeline().fit(X_train, y_train)
    print(f"test accuracy {pipeline.score(X_test, y_test):.4f}, classes {list(pipeline.classes_)}")
    joblib.dump(pipeline, os.path.join(mlprep.model_dir(NAME), "pipeline.joblib"))
    write_params(pipeline.named_steps["preprocessor"])

    preprocessor, classifier = pipeline.named_steps["preprocessor"], pipeline.named_steps["classifier"]
    features = len(preprocessor.get_feature_names_out())
    onnx_path = os.path.join(mlprep.model_dir(NAME), "model.onnx")
    export_classifier(classifier, features, onnx_path)
    session = mlprep.onnx_session(onnx_path)
    transformed = preprocessor.transform(X_test).astype(np.float32)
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
        frame = pd.DataFrame([row]).fillna(np.nan)
        if i < TEST_ROWS:  # the JSON row gives what the dataset row gives
            assert np.allclose(pipeline.predict_proba(frame), pipeline.predict_proba(X_test.iloc[[i]]), rtol=0, atol=0)
        reference = pipeline.predict_proba(frame)[0]
        predicted = pipeline.predict(frame)[0]
        piped = {"label": LABELS[predicted], "probability": float(reference[list(pipeline.classes_).index(predicted)])}
        agrees = result["label"] == piped["label"] and abs(result["probability"] - piped["probability"]) < 1e-5
        expected.append({"input": row, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        a = np.frombuffer(tensor, dtype=np.float32)
        b = np.frombuffer(port_pre.pre(text), dtype=np.float32)
        pre_diff = max(pre_diff, float(np.abs(a - b).max()) if a.shape == b.shape else float("inf"))
        ported = json.loads(port_post.post(proba))
        label_mismatches += ported["label"] != result["label"]
        post_diff = max(post_diff, abs(ported["probability"] - result["probability"]))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}")
    print(f"port vs verbatim: pre max abs diff {pre_diff:.3g}; post probability max abs diff {post_diff:.3g}, "
          f"label mismatches {label_mismatches}")


if __name__ == "__main__":
    main()
