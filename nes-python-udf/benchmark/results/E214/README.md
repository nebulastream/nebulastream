# E214: record fields that change their type, merge variables (2026-12-31)

## Question

tlhop_parser_cpe stayed rejected in E213. Each result dict changes `cpe_versions` from a set to a list
(`results[e]["cpe_versions"] = sorted(list(...))`), and then `results` changes from a dict to a list. The fork
compiles a dict literal with values of different types as a record with one type per key. Can a record field, and a
variable that only one path rebinds, change their type?

## Change

Fork commit 0737805c (parent 43914171), port codon-compiler port-version 60. NES: `maxUnionAttempts` 4 to 8 in
`CodonCompiler::compile`.

- Literal record keys (op.cpp, assign.cpp): `row["k"]` reads and `row["k"] = v` sets the field directly. Before, the
  record's `__getitem__` needed a realized record. A field such as `set()` then got NoneType as its element type
  before the later `row["tags"].add(x)` could set it.
- Record field hints (assign.cpp, collections.cpp): a field that gets a value of another type adds a union hint for
  that field of all records of the key list. On the retry, a literal gives the value the type of the first member
  that fits it and wraps it into the Union.
- Hint names (assign.cpp): a record class is `__nes_record_<hex of its key list>`. A retry can create the class
  before the literal that defines it (`results = {}` comes before the literals in the loop). A type with a union
  inside is `Union[A,B]`.
- Merge variables (NesRetyping, scoping.cpp): an if statement that rebinds x in some branches, without a type test,
  gets `x' = x` before it. A rebinding branch uses x' from the rebinding on, and the statements after the if
  statement use x'. Only x' can become a Union, and before the if statement, x keeps its type. Not when a branch
  binds x only in a nested statement (an elif).
- Union (union.codon): `__iter__` over the active member, `__repr__` of the active member.

## Setup

Fast loop on vcpkg buildtree src/9f5ed9f95e-4298f61365.clean (port 59 installed), libcodonc.a swapped into
cmake-build-relwithdebinfo-libstdcxx-none, runner relinked.

- `../E212/run_cases.sh RUNNER cases rows.tsv WORK e214` (`cases-results.txt`), and the same script on the E211
  (u1-u6), E212 and E213 cases.
- `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib
  --library-path /usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14` on tlhop_parser_cpe,
  splunk_firehose_process_records, the two tuplex zillow extract_price UDFs and the E210 cases (`real-udfs.jsonl`).
- Regression: `taskset -c 8-15 fuzz/regression.sh /tmp/psi-runners/records psi-records results/E214`
  (`psi-records-*.jsonl`), compared with E213 `psi-narrow-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (4 cases): all give the CPython result. d1: a record field from a set to a list (tlhop pattern). d2: a
  record field from an int to a str. d3: a dict iterated as a dict, then replaced by a list on one path and
  returned. d4: if/elif/else that rebind a variable in every branch.
- E210 r1-r9, E211 u1-u6, E212 l1-l6, E213 n1-n4: unchanged (ok). splunk_firehose_process_records: ok.
- Regression: tlhop_parser_cpe changed from reject to ok. No other changes. real-udfs: ok 173 to 174.
- tlhop_parser_cpe needs 3 retries (the loop variable `cpe`, the record field, the merge variable of `results`).
- The first regression run showed two diffs (tuplex_zillow_extract_price, tuplex_dirty_zillow_extract_price, result
  0): the merge variable did not see the rebinding in an elif. Fixed before the final run (d4).

## Open

- Each retry is a full new type check. tlhop compiles four times.
