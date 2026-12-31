# E211: union types for variables that change their type, also in loops (2026-12-31)

## Question

E210 renames a variable that an if statement rebinds to another type, but not in loops, and not when a value of
the old type and a value of the new type reach the same use (`x = 0`, then `x = x + 0.5` on some iterations). Can
such a variable be a Union of all its types, as Python allows, with a check of the active type at each use?

Codon has unions: `x: Union[int, float] = 0` in such a loop gives the CPython result. A bare `x: Union = 0` does not:
the union is sealed at the first read of x, before the type checker sees the assignment in the loop
(`'Union[int]' does not match expected type 'float'`).

## Change

Fork commit 8a5daedc (parent 560d6e86), port codon-compiler port-version 57, and `CodonCompiler::compile` in
`nes-python-udf/compiler/PythonUdfFilesystem.cpp`.

- Fork, `Cache::nesUnionHints`: a map from the position ("file:line:col") of the first binding of a local variable
  of a Python function, or of a loop variable, to a list of type names.
- Fork, `transformUpdate` (assign.cpp): an assignment whose value does not fit the variable's type adds both types
  to the hint of the variable, then reports the type error as before. A value that is no member of a hinted union
  also adds a hint and is a compile error. Before, `Union._new` raised "invalid union constructor" at run time.
- Fork, `transformAssignment`: the first binding of a variable with a hint is `x: Union[T1, ..., Tn] = E`.
- Fork, `ForStmt` (loops.cpp): a loop variable with a hint is replaced by a temporary variable, and the loop body
  starts with the first binding `x = tmp`.
- Type names are canonical class names with type arguments (`Value` of the json plugin is not visible by its short
  name in the user code).
- NES: if a compile fails and the hints changed, NES restores the base state and compiles the UDF again with all
  hints so far. At most 4 attempts. `restore()` also resets the cache's filesystem, so the loop sets it again.

Union values dispatch at each use: a method call or an operator branches on the tag. A member without the method
raises at run time, as in CPython.

## Setup

Fast loop on vcpkg buildtree src/eb37951262-d07542e1b5.clean (port 56 installed first), libcodonc.a and
include/codon/parser/cache.h swapped into cmake-build-relwithdebinfo-libstdcxx-none, runner relinked.

- `cases/u1.py`-`u7.py` with `cases/rows.tsv` (u7: `cases/rows7.tsv`): `nes-python-udf-runner --compiler Codon
  --entrypoint <module>.f --import-path DIR --returns VARSIZED --input ROWS --rounds 0 --escaped 1 --output OUT
  --compile-cache 0 --arg column:0:VARSIZED --python-compat 1`, compared with python3 (`cases-results.txt`).
- tlhop_parser_cpe, splunk_firehose_process_records, redshift_periscope_json_array_push: `codon_diff.py --build
  cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib --library-path
  /usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14 CASES` (`real-udfs-three.jsonl`).
- Regression: `taskset -c 8-15 fuzz/regression.sh /tmp/psi-runners/union psi-union results/E211`
  (`psi-union-*.jsonl`), compared with E210 `regression-retype-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (7 cases): all give the CPython result.
  - u1, u2: int to float in a loop (`x = x + 0.5`, `x += 0.5`). u6: the same with an operator after the loop.
  - u3: a dict that one path replaces with a list (`str(r)`).
  - u4: three types (int, str, float). Two retries: first `Union[int, str]`, then `Union[int, str, float]`.
  - u5: a union value as the argument of a generic function.
  - u7: a loop variable that one path rebinds to an int.
- Regression: no changes in any set (real-udfs 258, diff-compat 347, repros 137, urllib 9, benchmark 28).
- The three real UDFs stay rejected, at later errors:
  - tlhop_parser_cpe: the `cpe` loop variable (str to list) compiles now. Now it stops at line 72,
    `":".join([version, update])` with `version: Optional[str]`.
  - splunk_firehose_process_records: `data` is `Union[Value, str]` now. `data['source']` fails at compile time,
    because the union dispatch types `str.__getitem__(str)`. In CPython, `data` is always the Value at that line.
  - redshift_periscope_json_array_push: `arr = []` is a `List[T]` with an unknown T when `arr = json.loads(j)` fails.
    A hint needs realized types, so no hint is added.
- Compile time: each retry is a full new type check. In the small cases, the compile took about 100-250 ms more than
  with an explicit annotation (single runs).

## Open

- The union is the type of the variable in the whole function. Where the active type is known (splunk), renaming as
  in E210, extended to loop bodies, would give a plain type.
- Variables whose first type is not realized yet (`arr = []`).
- Function parameters get no hint.
