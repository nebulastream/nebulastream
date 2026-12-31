# E213: narrowing after truthiness tests (2026-12-31)

## Question

tlhop_parser_cpe stopped at `if version: r = ":".join([version, update])` in E212: `version` is an
`Optional[str]`, and `str.join` needs `str` items. In Python, an Optional that passes `if version:` is not None. The
fork's narrowing pass handled only `x is None` and `x is not None`. Can it also handle truthiness tests?

## Change

Fork commit 43914171 (parent 7298bc3b), port codon-compiler port-version 59, `NesNarrowing` in
`codon/parser/visitors/scoping/scoping.cpp`:

- `if x: <body>` and `if x and ...: <body>` (each operand of `and` that is a name): the body uses
  `x' = __nes_narrow__(x)`, up to the first statement that binds x again.
- `if not x: <block that always leaves>`: the statements after the if statement use `x'`.
- `__nes_narrow__` unwraps an Optional and returns any other value as it is.
- Not for a name that a nested function, lambda or class mentions, nor for a name that the condition binds.

## Setup

Fast loop on vcpkg buildtree src/5a92ab6d9e-ffcebe5f3e.clean (port 58 installed), libcodonc.a swapped into
cmake-build-relwithdebinfo-libstdcxx-none, runner relinked.

- `../E212/run_cases.sh RUNNER cases rows.tsv WORK e213` (`cases-results.txt`).
- `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib
  --library-path /usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14` on tlhop_parser_cpe
  (`tlhop.jsonl`).
- Regression: `taskset -c 8-15 fuzz/regression.sh /tmp/psi-runners/narrow psi-narrow results/E213`
  (`psi-narrow-*.jsonl`), compared with E212 `psi-loops-*` by `../E206/compare_regression.py`.

## Result

- `cases/` (4 cases): all give the CPython result. n1: `if version:` (tlhop pattern). n2: `if a and b:`. n3:
  `if not x: return`. n4: the body rebinds x to None, and the uses after the rebinding keep the Optional.
- Regression: no changes in any set.
- tlhop_parser_cpe gets past the join. It stays rejected at line 77: `results = [v for v in results.values()]`
  makes the dict a list, and before it, `results[e]["cpe_versions"] = sorted(list(...))` changes a value of each
  result dict from a set to a list. The result dicts are records with one type per key (fork: dict literals with
  values of different types), so the set-to-list change of a record field is not possible.

## Open

- Record fields that change their type (tlhop).
