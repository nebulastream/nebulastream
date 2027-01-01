# E216: manual ports of the four real UDFs that Codon rejects because of JSON values (2027-01-01)

From E216 on, a real UDF that Codon rejects gets a manual port. The Codon fork gets no more fixes for them. The coverage
count keeps the unported and the ported UDFs apart, and each port records how many lines it changed.

## Selection

Of the 50 real UDFs that import json, 20 were ok in E215. The E215 rejects that name the JSON `Value` type:

- kubeflow_extract_domains: a `Value` goes into `urlparse`, which has no annotation. Codon also compiles the bytes
  branch of urllib's `_coerce_args`, which calls `Value.decode`.
- redshift_periscope_json_array_push: `arr = []` in one branch, `arr = json.loads(j)` in the other (List vs Value).
- redshift_aws_f_cosine_similarity: Codon's `numpy.array` cannot take a `Value`.
- moesif_firehose_rule_match: `get_path` returns the `MISSING = object()` sentinel or a `Value`.

No real UDF passes a `Value` to a parameter that is annotated `str`. An implicit Value→str conversion helps none of them.

## Ports

| UDF | Changed code lines | Change |
|---|---|---|
| kubeflow_extract_domains | 2 (+2 −1) | Added the missing `import re` (upstream bug, see below). `urlparse(str(link))`. |
| redshift_periscope_json_array_push | 2 | `arr = []` became `arr = json.loads("[]")` in the two places. |
| redshift_aws_f_cosine_similarity | 2 | `numpy.array([float(x) for x in json.loads(v)])` for the two vectors. |
| moesif_firehose_rule_match | 27 replaced by 39 | Four steps, see below. |

Each file has `ported=1` in its `real-udf` header and a `Ported:` comment that gives the line count and the reason.

kubeflow_extract_domains: the upstream code uses `re.search` with no import of `re`. In CPython every call raises
NameError and the bare `except:` catches it, so every element was None. Before E216 the reference result was all nulls.
With `import re` the reference gives the domains.

moesif_firehose_rule_match: each Codon rejection hid the next one. The port took four steps:

1. The `MISSING = object()` sentinel became `json.loads("null")`. An absent path now looks like a JSON null. No sample
   row has a path that does not resolve.
2. The `OPERATORS` dict of lambdas became the if chain `_apply`. Codon rejected the index with a run-time key ("expected
   static expression"). The regex operator now raises KeyError. No rule in the samples gives a pattern.
3. `_text` no longer rebinds `value` to a str (Optional[bool] vs Optional[Value]).
4. `value is None` became `value == None` in `_text` and `_number`. For Codon a JSON null is a `Value`, and `is None`
   is always False for it.

## Codon bugs found (not fixed)

- Wrong result without an error: with `get_path` returning `Optional[Value]` (step 1 with None in place of
  `json.loads("null")`), row 6 (`metadata.trial equals false`) gave False, CPython True. The cause is probably that
  `isinstance(value, bool)` on an `Optional[Value]` is decided statically and does not call `Value.__isinstance__`.
  This cause is not confirmed.
- `isinstance(value, type(None))` stops the compiler with an assertion: `cannot find 'type.__new__:0'`
  (translate.cpp:201).
- `value is None` for a JSON null `Value` is False, CPython gives True. No error.

## Results

- Fork 2540e5c7 (unchanged), NES base 1d1156d712, runner of cmake-build-relwithdebinfo-libstdcxx-none, python_compat 1,
  taskset -c 8-15.
- `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --python-compat 1`:
  - json_array_push and moesif: ok (ports-plain.jsonl).
  - cosine_similarity, with `--reference-python /data-ssd/lukas/nes-ml-venv-314/bin/python` (numpy 2.5.5): ok
    (ports-numpy.jsonl).
  - kubeflow, with `--library-path nes-python-udf/benchmark/fuzz/pylib --library-path /usr/lib/python3.14
    --overlay-path nes-python-udf/codon-overlays/cpython-3.14`: ok (ports-urllib.jsonl).
- Real-UDF suite (expected from E215 and the runs above, no new full run): 174 unported ok, plus 2 ported ok
  (json_array_push, moesif). regression.sh gives no `--reference-python`, and the system python3 has no numpy, so
  cosine_similarity will be a diff (cpython-error) there. kubeflow is ok only in the urllib suite, as the real-UDF suite
  runs without CPython's library. The urllib suite is now 9 of 9 ok.
