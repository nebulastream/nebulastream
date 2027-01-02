# E217: json.Value toward Dyn: a dict layout with Value keys, and a JSON null that is None (2027-01-02)

First step from json.Value toward a general dynamic value (Dyn). Two changes: JSON objects keep their members in a
`Dict[Value, Value]`, and a JSON null is None for `is None`, `isinstance` and `!= None`.

## Change

json plugin (nes-python-udf/codon-plugins/json/codon/json.codon):

- An object keeps its members in `members: Dict[Value, Value]` (the fork's dict keeps insertion order). Before, it kept
  two parallel lists, `names: List[str]` and `elements`, with a linear search and str keys only.
  - Keys may be any hashable Value: `d[7] = x` works, and `json.dumps` writes the key as `"7"` (`_dump_key`, as CPython
    converts str, int, float, bool and None keys).
  - A repeated key in the JSON text keeps its first position and takes the last value, as in CPython. Before, both
    entries were kept.
  - Object equality looks keys up in the other dict. Before, it compared every pair of names.
  - `keys()` gives `List[Value]`, `items()` gives `List[Tuple[Value, Value]]`. Before, the keys were `str`.
- `get(key, default=None)` returns a Value: the member, or the default converted to a Value (None gives a JSON null).
  Before, it returned `Optional[Value]`, and a JSON null member also became an empty Optional.
  `pop(key, default)` and `setdefault(key, default=None)` convert the default the same way.
- `Value.__is_none__`: True for a JSON null.
- `Value.__eq__` takes an Optional (the `None` literal of `value != None` arrives as one).
- Conditions that mix a run-time kind test with a static `isinstance` are split into separate ifs (see the memory rule
  on static and traced conditions).

Codon fork (ls-1801/codon nebulastream, on 2540e5c7):

- `x is None` calls `x.__is_none__()` when the class of x has that method (op.cpp, transformBinaryIs). For an Optional
  of such a class it calls `Optional._nes_is_none`: empty, or a value that is None.
- `isinstance(x, T)` for an Optional of a class with `__isinstance__` calls `Optional._nes_isinstance` (special.cpp).
  Before, the result was statically False, a wrong result without an error (found in E216 with moesif_firehose_rule_match).

## Results

- Probe cases cases/d1, d2 (dict layout), n1, n2 (None, Optional[Value] with isinstance), rows.tsv: all 4 give the
  CPython result (run_cases.sh).
- Throughput A/B (perf/jp.py: json.loads of a 10-member object, two lookups, `get(...) is None`; 20000 rows,
  perf/rows.tsv from perf/gen_rows.py, not committed; 5 rounds; taskset -c 8; same fork build, old and new json.codon; perf/ab.txt): old 4701, 4769, 4795
  ns/row; new 4648, 4671, 4681 ns/row. Same output. The new layout is not slower.
- Regression (`taskset -c 8-15 fuzz/regression.sh cmake-build-relwithdebinfo-libstdcxx-none psi-dict results/E217`,
  psi-dict-*.jsonl) against E215: real-udfs {ok 176, reject 40, diff 4, reference-error 38}, diff-compat
  {ok 267, reject 10, diff 70}, repros {ok 105, diff 20, reject 7, reference-error 5}, urllib {ok 9}, benchmark {ok 28}.
  The only changes are the four E216 ports (moesif and json_array_push to ok, cosine_similarity to diff because the
  reference has no numpy, kubeflow to ok in the urllib suite).

## Problems found on the way

- First regression run: splunk_firehose_process_records went ok → diff. `data.get('fields') != None` compared a Value
  with the `None` literal, which arrives in `Value.__eq__` as an Optional; no branch took it, so the comparison said "not
  equal". Fixed with the Optional branch in `__eq__`.
- Second regression run: bigquery_docs_parse_email went ok → reject. Its result is an `Optional[Value]`, and with the
  new isinstance of an Optional, `isinstance(value, bytes)` in NES's `_nes_result_bytes` became a run-time test, so
  Codon compiled the bytes branch for a Value. Fixed: `_nes_result_bytes` unwraps an Optional right after the
  `__nes_str__` test (PythonUdfCompiler.cpp).
- Step 4 of the E216 moesif port (`value is None` → `value == None`) is no longer necessary. The port is kept as it is.

## Versions

- Codon fork ls-1801/codon nebulastream d2fc6cf0 (parent 2540e5c7), pushed to nebulastream and ls/pending-static-if.
- NES: port codon-compiler REF d2fc6cf0, SHA512 of the GitHub archive, port-version 62. The measured runner was built
  with the fast loop (fastloop.sh, a copy of the E215 script) on port 61; the next NES build installs port 62.
