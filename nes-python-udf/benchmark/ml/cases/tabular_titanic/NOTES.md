# tabular_titanic

## Model

- Data: OpenML "titanic" version 1, cached in `$ML_MODELS/tabular_titanic/`. Split: `train_test_split(test_size=0.2, random_state=0)`.
- Pipeline (scikit-learn example "Column Transformer with Mixed Types"): age, fare -> SimpleImputer(median) + StandardScaler.
  embarked, sex, pclass -> SimpleImputer(most_frequent) + OneHotEncoder(handle_unknown="ignore"). Classifier: LogisticRegression.
  The example also has SelectPercentile(chi2) after the encoder. This case does not use it (task specification).
- Test accuracy: 0.7901. Classes: "0" (died), "1" (survived).
- prepare.py saves the fitted pipeline as `$ML_MODELS/tabular_titanic/pipeline.joblib`. The verbatim UDFs load it at import.
- Input row: one VARSIZED JSON object with the raw columns, for example
  `{"pclass": 3, "sex": "male", "age": null, "fare": 8.05, "embarked": null}`. A missing value is JSON null.
  The runner declares UDF arguments NOT NULL, so typed arguments cannot carry a missing age.
- Inputs: 12 rows of the test split (3 with a missing age), and 5 edge rows: missing age and embarked, missing fare,
  unseen categories (pclass 4, sex "other", embarked "X"), extreme numbers (age 120, fare 1e6), negative age.

## Export and ovc

- skl2onnx (1.20.0, `zipmap: False`) makes `ai.onnx.ml.LinearClassifier`. ovc rejects it:
  "OpenVINO does not support the following ONNX operations: ai.onnx.ml.LinearClassifier".
- prepare.py builds the ONNX graph from standard operators: Gemm (weights [0, coef], bias [0, intercept]) and Softmax.
  softmax([0, z]) = [1 - sigmoid(z), sigmoid(z)], which is predict_proba of a binary LogisticRegression.
- `model.onnx`: input `x` float32 [1, 10], output `probabilities` float32 [1, 2].
- onnxruntime vs classifier.predict_proba on the 262 test rows: max abs diff 8.3e-8.
- ovc accepts it. OpenVINO model: input [1, 10] f32, output [1, 2] f32 (MatMul, Add, SoftMax).

## Agreement

- Pipeline.predict_proba vs pre + ONNX + verbatim post: 17 of 17 rows agree (label equal, probability within 1e-5).
- Port vs verbatim in CPython: pre max abs diff 0, post probability max abs diff 0, 0 label mismatches.
- Verbatim pre needs `.fillna(np.nan)` (marked Wrapper). Without it, a JSON null in `embarked` stays `None` in an
  object column. SimpleImputer does not see `None` as missing, so OneHotEncoder gives all zeros (an unknown category)
  instead of the most frequent port "S". A null age works without it.

## codon_diff (Codon, NES build cmake-build-relwithdebinfo-libstdcxx-none)

The reference Python is `$ML_PYTHON` with `--with pandas==2.3.3` (pandas is not in env.sh).

| UDF | status | first error line |
|---|---|---|
| verbatim_pre.py | reject | `no module named 'joblib' (fc_verbatim_pre.py:17:1)` |
| verbatim_post.py | reject | `no module named 'joblib' (fc_verbatim_post.py:14:1)` |
| port_pre.py | ok | (after the 2 `NES:` changes below) |
| port_post.py | ok | |

Lines of code (no comments, no blank lines): port_pre.py 16, port_post.py 7.

## Codon gaps

- Heterogeneous list literal: `CATEGORICAL` holds `(str, str, List[str])` and `(str, int, List[int])` (pclass is int).
  Codon: "'Tuple[str,int,List[int]]' does not match expected type 'Tuple[str,str,List[str]]'" at
  generated/tabular_titanic_params.py:9. Change (`NES:` in prepare.py:104, port_pre.py:26): the generator writes the
  values as str, and the port compares `str(value)`.
- `values[name] is None` (also `== None`) is always False for a JSON null from `json.loads` in Codon. It compiles,
  then `float(value)` raises "float() argument must be a string or a number, not 'NoneType'" (5 of 17 rows), and a
  null embarked would become "None" silently. At port_pre.py:21 and :25 (originally `value = values[name]`).
  Change (`NES:`): `values.get(name) is None`, which works.
- Side finding (probe, not in the case): `isinstance(v, type(None))` crashes the Codon compiler
  ("Assert failed: cannot find 'type.__new__:0'").
