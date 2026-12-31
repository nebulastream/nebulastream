# E210: variables that change their type in an if statement (tail duplication) (2026-12-31)

## Question

Python lets a variable change its type (`string = string.encode(...)`, `query = query.items()`). Codon gives a
variable one type, so E209 needed overlays for urllib.parse `quote` and `quote_from_bytes`, and `urlencode` stayed
rejected. Can the fork handle the retyping instead?

## Change

Fork commit 560d6e86 (parent 66d86e23), port codon-compiler port-version 56, `NesRetyping` in
`codon/parser/visitors/scoping/scoping.cpp`. For an if statement that rebinds a variable x (`x = E` as a statement of
a branch), when x is bound before the if statement and used after it:

- Every branch that can reach the end rebinds x: from the rebinding on, the branch and the statements after the if
  statement use a new variable (`__nes_retyped_<x>_<n>`). No code is copied.
- The condition is a type test (isinstance, hasattr, with not, and, or) and only some branches rebind x: the
  statements after the if statement are copied to the end of each branch that can reach the end (tail duplication).
  A rebinding branch uses the new variable. Codon resolves the type test at compile time and drops the other branch,
  so only one copy is compiled.

Limits: only in the function body and in branches of if statements, not in loops, try or with. In a branch, a name
that a statement after the enclosing if statements mentions is not changed. Not for names used by a nested function,
lambda or class, nor for global or nonlocal names. No copy of statements that declare a global, a function or a
class. At most four copies per function.

Overlay `nes-python-udf/codon-overlays/cpython-3.14/urllib/parse.py`: `quote` and `quote_from_bytes` removed again
(E209). The typed `_Quoter` stays.

## Setup

Runner: fork 560d6e86, fast loop on buildtree src/76f00c1fab-81d54abe71.clean (port 55 installed first), libcodonc.a
swapped into cmake-build-relwithdebinfo-libstdcxx-none, runner relinked. `codon_diff.py --build
cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib --library-path
/usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14 CASES` on `cases/`, the E209 and E208
cases and tlhop_parser_cpe (`cases.jsonl`). `taskset -c 8-15 fuzz/regression.sh <runner copy> psi-retype2 <dir>`,
compared with E209 `regression-nonedef-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (10 cases): r1-r9 ok, the same as CPython. r10 reject on purpose (x used after the enclosing if).
  - r1 `if isinstance(text, str): text = text.split(",")`, then a loop over text; r9 the same in an `if text:`.
  - r2, r6 every branch rebinds (str to int, int to int); r4 both branches make safe into bytes.
  - r3 `if hasattr(q, "items"): q = q.items()`, called with a dict and with a list of tuples.
  - r5 a lambda mentions x: not changed, compiles as before. r7 an earlier branch returns. r8 a branch with return.
- urllib.parse without the quote overlay: `quote`, `quote(safe="")`, `quote_plus` (E209 m5, 5 inputs, non-ASCII
  too) and `urlencode` (m8, rejected in E209) are ok. E208 m5 (all three) is ok.
- The first build crashed on urllib.parse (`bad branch` assertion of the scoping visitor): the copied rest of
  `unquote_to_bytes` held `global _hextobyte`. Statements with a global, function or class declaration are no
  longer copied.
- Regression (779 cases): 1 status change against E209, redshift_periscope_json_array_sort reject to ok
  (`arr = sorted(arr, ...)` in both branches after `arr = json.loads(j)`). No other status change, 0 changed
  differences.

## Open

- tlhop_parser_cpe: retyping in a loop (`cpe` from str to list) and `results` from dict to list on one path only.
- splunk_firehose_process_records: `data` from a json Value to str.
- dbmdz_parse_facebook_links: returns a list where the signature has str (CPython does the same).
