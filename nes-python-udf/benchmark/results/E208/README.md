# E208: `__missing__` for dict subclasses in the Codon fork (2026-12-30)

## Question

E207 made a subclass of a stdlib class without RTTI (for example `class _Quoter(dict)`) inherit statically. Codon
dicts did not call `__missing__`, so `q[k]` for a missing key raised KeyError. CPython calls `__missing__` of the
subclass. urllib.parse `quote` depends on it (`_Quoter`).

## Change

Fork commit 71647faf (parent 282d6fae), port codon-compiler port-version 54,
`stdlib/internal/types/collections/dict.codon`:

- `Dict.__getitem__`: for a missing key, `if hasattr(self, "__missing__"): return self.__missing__(key)`, else
  KeyError.
- `Dict.__dict_do_op_throws__` (`d[k] op= v`): for a missing key, `self[key] = op(self.__missing__(key), v)`.
- The subclass inherits statically, so `self` in the copied method is the subclass, and `hasattr` is resolved at
  compile time. A plain dict keeps the KeyError path without a check.
- `get()` and `in` do not call `__missing__`, as in CPython. `defaultdict` keeps its own `__getitem__`.

## Setup

Runner: fork 71647faf, built with the fast loop (buildtree src/a3b400f894-d0bc3521fc.clean, `ninja codonc`,
libcodonc.a swapped into cmake-build-relwithdebinfo-libstdcxx-none, `nes-python-udf-runner` relinked).

Commands, from the repository root:

- `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --results ... results/E208/cases/*.py
  results/E208/probe/p1.py` (`cases-missing.jsonl`)
- the same with `--library-path nes-python-udf/benchmark/fuzz/pylib --library-path /usr/lib/python3.14
  --overlay-path nes-python-udf/codon-overlays/cpython-3.14` for `miss_m5.py` (`case-m5-urllib.jsonl`)
- `taskset -c 8-15 fuzz/regression.sh <runner copy> psi-missing <dir>` (`regression-missing-*.jsonl`), compared with
  E207 `regression-static-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (7 cases): 6 ok, 1 reject. Before the change, m1, m2, m3 and m6 gave KeyError.
  - m1: a `_Quoter`-like cache (`q[ord(c)]`, `__missing__` stores the value).
  - m2: `c[ch] += 1` with `__missing__` returning 0.
  - m3: `get()` and `in` do not call `__missing__`; `c[s]` does.
  - m4: a plain dict still raises KeyError.
  - m6: the bound method `Q().__getitem__` with `map`, as in `quote_from_bytes`.
  - m7: `defaultdict` is not changed.
  - m5 (urllib `quote`, `quote_plus`, `urlencode`): reject, not caused by `__missing__`, see Open.
- Regression (779 cases): 0 status changes and 0 changed differences against E207.

## Open

- `quote` is rejected: `'Optional[str]' does not match expected type 'Optional[NoneType]'` at `errors = 'strict'`
  (urllib/parse.py:946). Reduced in `probe/`: a second `if b is None: b = ...` for a parameter whose default is None,
  inside a static `if isinstance(s, str):` block, is rejected (p5, p3). The same code without the `isinstance` block
  compiles (p2, p4, p6, p7).
- `bytes.decode(encoding, 'replace')`: still only strict UTF-8 (the two urllib diffs).
