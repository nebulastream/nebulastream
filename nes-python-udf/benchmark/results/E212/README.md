# E212: retyped variables in loop bodies and branches (2026-12-31)

## Question

E211 makes a variable that gets values of different types a Union for the whole function. In
splunk_firehose_process_records, `data` is a json `Value` in the first part of the loop body and a `str` after an
if statement. As `Union[Value, str]`, `data['source']` does not compile. Can the E210 renaming give each part of the
body its own plain type?

## Change

Fork commit 7298bc3b (parent 8a5daedc), port codon-compiler port-version 58. NES: the base64 and json plugins.

- Fork, `NesRetyping` (scoping.cpp):
  - The walk goes into for and while bodies. In a body, a name can get a new variable only if each iteration binds
    it before it reads it: the loop target, or a name whose first mention in the body is a statement `x = E` where E
    does not mention x. So the next iteration reads the same value as before. Statements after the loop, the else
    block and the condition of a while loop count as statements after the body.
  - In a branch or a loop body, a rebinding `x = E` gives x a new variable to the end of the block, if x is bound
    before and no statement after the block mentions it.
  - Targets with tuples and stars (`part, *cpe = cpe.split(":")`) count as rebindings.
- Fork, union hints (assign.cpp, loops.cpp): the key holds the name too. A declaration that scoping adds before
  branches that bind a name had the position of another binding, so two variables got one key. A declaration without
  a value has a key now.
- NES, `codon-plugins/compat/codon/base64.codon`: `b64encode`, `urlsafe_b64encode`, `b16encode` and `b32encode`
  raise `TypeError("a bytes-like object is required, not '<type>'")` when the call runs, as CPython does. Before, a
  compile error also rejected a call on a path that does not run (splunk: `if IS_PY3: ... else:
  base64.b64encode(text)`).
- NES, `codon-plugins/json/codon/json.codon`: `json.dumps` of a union value serializes its active member.

## Setup

Fast loop on vcpkg buildtree src/512a97ff0e-1dd3bc7d4a.clean (port 57 installed), libcodonc.a and
include/codon/parser/cache.h swapped into cmake-build-relwithdebinfo-libstdcxx-none, runner and plugins rebuilt.

- `run_cases.sh RUNNER cases rows.tsv WORK e212`: each `cases/l<n>.py` `f(text)` with the runner (`--rounds 0
  --compile-cache 0 --python-compat 1`) and with python3 (`cases-results.txt`). The same script on the E211 cases
  u1-u6.
- `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib
  --library-path /usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14 CASES` on
  tlhop_parser_cpe, splunk_firehose_process_records, redshift_periscope_json_array_push and the E210 cases
  (`real-udfs-and-e210.jsonl`, before the base64 and json changes), and on splunk and trivadis_ball_possession
  (`splunk-trivadis.jsonl`, final).
- Regression: `taskset -c 8-15 fuzz/regression.sh /tmp/psi-runners/loops psi-loops results/E212` (`psi-loops-*.jsonl`),
  compared with E211 `psi-union-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (6 cases): all give the CPython result.
  - l1: each iteration binds `data` to a dict, both branches rebind it to a str (splunk pattern).
  - l2: a loop variable that a branch rebinds by star unpacking (tlhop pattern).
  - l3: a loop-carried variable keeps its value across iterations (no new variable; E211 union).
  - l4: a while loop whose condition reads the rebound name (no new variable).
  - l5: a branch-local rebinding of a parameter. l6: nested loops.
- E211 cases u1-u6 and E210 cases r1-r9: unchanged (ok). r10 stays rejected on purpose.
- Regression: splunk_firehose_process_records and trivadis_ball_possession changed from reject to ok. No other
  changes. real-udfs: ok 171 to 173, reject 46 to 44.
- Still rejected: tlhop_parser_cpe (`":".join([version, update])` with `version: Optional[str]`),
  redshift_periscope_json_array_push (`arr = []` has no realized type when `arr = json.loads(j)` fails).

## Open

- `Optional[str]` items in a list for `str.join` (tlhop).
- Union hints for variables whose first type is not realized yet (`arr = []`).
- Retyping in try and with blocks.
