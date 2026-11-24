# tabular_adult

## Model

- Data: OpenML "adult" version 2, cached in `$ML_MODELS/tabular_adult/`. Split: `train_test_split(test_size=0.2, random_state=0)`.
- Pipeline: ColumnTransformer with OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1,
  encoded_missing_value=-1) for the 8 categorical columns, and the 6 numeric columns passed through.
  Classifier: HistGradientBoostingClassifier(random_state=0).
- `encoded_missing_value=-1` is an addition to the task specification. A missing category becomes -1 like an unknown
  one, so the model input has no NaN for a missing category (see the hummingbird finding below).
- Test accuracy: 0.8741. Classes: "<=50K", ">50K".
- prepare.py saves the fitted pipeline as `$ML_MODELS/tabular_adult/pipeline.joblib`. The verbatim UDFs load it at import.
- Input row: one VARSIZED JSON object with the 14 raw columns (dataset names, for example "marital-status"). A missing
  value is JSON null.
- Inputs: 12 rows of the test split (none has a missing value), and 5 edge rows: missing workclass, occupation and
  native-country, unseen categories, extreme numbers (fnlwgt 1e9, capital-gain 1e8, hours 168), zeros, missing age.
- Post: ">50K" if its probability is above 0.5, else "<=50K", as `{"label", "probability"}` JSON.

## Export and ovc

- skl2onnx 1.20.0 cannot convert HistGradientBoostingClassifier of scikit-learn 1.9.1:
  "TypeError: Field onnx.AttributeProto.ints: Expected an int, got a boolean" in make_attribute.
- For tree models skl2onnx makes `ai.onnx.ml.TreeEnsembleClassifier` (checked with GradientBoostingClassifier).
  ovc rejects it: "OpenVINO does not support the following ONNX operations: ai.onnx.ml.TreeEnsembleClassifier".
- Used: hummingbird-ml 0.4.11 (`--with hummingbird-ml==0.4.11`), backend "torch", then `torch.onnx.export(dynamo=False)`
  of the probabilities only. Hummingbird's own "onnx" backend needs onnxscript (torch's dynamo exporter), so the case
  does not use it. Hummingbird takes only integer class labels: prepare.py converts a copy with `classes_ = [0, 1]`
  (same order as "<=50K", ">50K").
- `model.onnx`: input `x` float32 [1, 14], output `probabilities` float32 [1, 2]. Only standard operators
  (Gather, GatherElements, LessOrEqual, Where, ReduceSum, Sigmoid, ...).
- ovc accepts it. OpenVINO model: input [1, 14] f32, output [1, 2] f32.
- onnxruntime vs classifier.predict_proba on 2000 test rows (no NaN after the encoder): max abs diff 1.1e-7.
- Finding: hummingbird does not follow HistGradientBoosting's missing-value branches. With NaN in the input, the
  probabilities differ by up to 0.087 (tree_trav, perf_tree_trav) or 0.96 (gemm) on test rows with a missing category
  when the encoder gives NaN. This is why the encoder gives -1 for missing categories.

## Agreement

- Pipeline.predict_proba vs pre + ONNX + verbatim post: 16 of 17 rows agree (label equal, probability within 1e-5).
  The row with a missing age differs: 0.99674 (sklearn) vs 0.99163 (ONNX), same label. The training data has no
  missing numbers, and the NaN in the model input goes another way in hummingbird's trees.
- Port vs verbatim in CPython: pre max abs diff 0 (NaN at the same places), post probability max abs diff 0,
  0 label mismatches.
- Verbatim pre needs `pd.DataFrame([...], dtype=object)` (marked Wrapper). Without it, a one-row frame makes a
  column of only null float64, and OrdinalEncoder.transform raises "TypeError: ufunc 'isnan' not supported".

## codon_diff (Codon, NES build cmake-build-relwithdebinfo-libstdcxx-none)

The reference Python is `$ML_PYTHON` with `--with pandas==2.3.3` (pandas is not in env.sh).

| UDF | status | first error line |
|---|---|---|
| verbatim_pre.py | reject | `no module named 'joblib' (fc_verbatim_pre.py:17:1)` |
| verbatim_post.py | reject | `no module named 'joblib' (fc_verbatim_post.py:14:1)` |
| port_pre.py | ok | (after the 2 `NES:` changes below) |
| port_post.py | ok | (after the `NES:` change below) |

Lines of code (no comments, no blank lines): port_pre.py 12, port_post.py 7.

## Codon gaps

- `Dict[str, int].get` with a `json.Value` key: "no function 'Dict.get' with arguments (Dict[str,int], Value, int)" at
  port_pre.py:21. Change (`NES:`): `codes.get(str(values[name]), -1)`.
- `values[name] is None` is always False for a JSON null from `json.loads` in Codon (same gap as tabular_titanic).
  At port_pre.py:23. Change (`NES:`): `values.get(name) is None`.
- `float32 > float`: "unsupported operand type(s) for >: 'float32' and 'float'" at port_post.py:14 (`proba[1] > 0.5`).
  Change (`NES:`): `float(proba[1]) > 0.5`.
