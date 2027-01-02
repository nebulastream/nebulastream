# E218: an Optional[json.Value] acts as a Value: an empty Optional unwraps to a JSON null (2027-01-02)

Second step from json.Value toward Dyn. An `Optional[Value]` now behaves as a `Value`: an empty Optional is the same as a
JSON null.

## Why at run time, not in the types

Codon gives the `None` literal the type `Optional[?]`. The inner type is fixed later, when a Value meets it
(`x = None` and later `x = d["a"]`, `return None` and `return value`). At that point the variable already has the type
Optional, so a collapse into the type `Value` would need a hint and a second compile, as the union hints do. The collapse
is done at run time instead, where Codon unwraps an Optional.

## Change

Codon fork (ls-1801/codon nebulastream, on d2fc6cf0), stdlib/internal/types/optional.codon:

- `unwrap(opt)`: for an empty Optional of a type T that has `__nes_null__`, it returns `T.__nes_null__()` and does not
  raise. Codon calls `unwrap` for a method call on an Optional, for an Optional argument where a T is expected, and for
  operators, so all of them now see a JSON null.
- `Optional.__eq__` and `__ne__` compare the unwrapped values for such a T (a null equals a null).

json plugin: `Value.__nes_null__()` gives `Value(KIND_NULL)`.

The E217 special cases stay necessary: `Optional._nes_is_none` (for `is None`), `Optional._nes_isinstance` (isinstance
of an Optional is otherwise static), and the Optional unwrap in `_nes_result_bytes`. They no longer need to agree with
a separate "empty" state, because empty and null now act the same.

Still different from a real collapse: the static type stays `Optional[Value]`, so a `List[Optional[Value]]` (from
`[v, None]`) does not fit a parameter typed `List[Value]`.

## Results

- Probe cases/o1.py (rows.tsv): a function that returns a Value or None; `is None`, `== None`, `== "a@b.c"`, a method
  call on the result, isinstance, `x + 1`, json.dumps of a list with None. E218 gives the CPython result, including the
  messages `'NoneType' object has no attribute 'lower'` and `unsupported operand type(s) for +: 'NoneType' and 'int'`.
  The E217 runner raised `optional unpack failed: expected Value, got None` on rows 2 and 3.
- The E217 probes d1, d2, n1, n2: still ok.
- Regression (`taskset -c 8-15 fuzz/regression.sh cmake-build-relwithdebinfo-libstdcxx-none psi-null results/E218`,
  psi-null-*.jsonl): no change against E217 (real-udfs ok 176, reject 40, diff 4, reference-error 38; diff-compat ok 267;
  repros ok 105; urllib ok 9; benchmark ok 28).

## Versions

- Codon fork ls-1801/codon nebulastream 25086057 (parent d2fc6cf0), pushed to nebulastream and ls/pending-static-if.
- NES: port codon-compiler REF 25086057, SHA512 of the GitHub archive, port-version 63; the next NES build installs it.
  The runner was built with the fast loop (fastloop.sh) on port 62
  (buildtree src/2ee751eea1-545238eab4.clean).
