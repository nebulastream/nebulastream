# E209: None-default parameters rebound in an if branch, and urllib.parse quote (2026-12-30)

## Question

E208 left urllib.parse `quote` rejected: "'Optional[str]' does not match expected type 'Optional[NoneType]'" at
`errors = 'strict'`. Why, and what else does `quote` need?

## Cause

The fork's scoping pass `nesRebindNoneDefaults` rewrites `if p is None: p = E` for a parameter whose default is None
into a new variable (`p' = __nes_none_default__(p, lambda: E)`). It looked only at the top-level statements of a
function. In `quote` the rebindings are inside `if isinstance(string, str):`. There the call passes
`Optional[NoneType]`, `p is None` becomes static, and `p = 'strict'` does not match the type of p. The typecheck log
(`NES_CODON_DEBUG=T`) of the reduced case `cases/p5.py` showed it; `cases/p2.py` (top level) gets the rewrite.

## Change

- Fork commit 66d86e23 (parent 71647faf), port codon-compiler port-version 55,
  `codon/parser/visitors/scoping/scoping.cpp`: the rewrite also looks into both branches of an if statement that binds
  p, when no later statement of an enclosing block mentions p. Each branch gets its own variable
  (`__nes_<p>_b<n>_<i>`). Top-level names are unchanged. A rebinding in a loop, or a parameter used after the if
  statement, is not rewritten (old behavior).
- Overlay `nes-python-udf/codon-overlays/cpython-3.14/urllib/parse.py`:
  - `quote` and `quote_from_bytes` give the encoded value a new name: `string = string.encode(...)` (str to bytes) and
    `safe = safe.encode(...)` change the type of a variable.
  - `_Quoter` is `Dict[int, str]` with `safe: Set[int]`: the untyped dict subclass left the key, value and field types
    unbound, and they defaulted to NoneType.

## Setup

Runner: fork 66d86e23, fast loop on buildtree src/51d60bd8bd-aea38a42b0.clean (port 54 installed first, then
`ninja codonc`, libcodonc.a swapped into cmake-build-relwithdebinfo-libstdcxx-none, runner relinked). Commands as in
E208: `codon_diff.py --build cmake-build-relwithdebinfo-libstdcxx-none --library-path nes-python-udf/benchmark/fuzz/pylib
--library-path /usr/lib/python3.14 --overlay-path nes-python-udf/codon-overlays/cpython-3.14 CASES`, and
`taskset -c 8-15 fuzz/regression.sh <runner copy> psi-nonedef <dir>`, compared with E208 `regression-missing-*`.

## Result

- `cases/` without the overlay change (`cases-before-overlay.jsonl`):
  - p2, p4-p7, p9: ok. p5 (two rebindings in an isinstance block) and p9 (rebindings in if and elif) were rejected
    before.
  - p3, p11: diff, only the known `encode`/`decode` limits (encoding name ignored, decode strict UTF-8 only).
  - p8 (parameter used after the if) and p10 (rebinding in a loop): reject, as before, on purpose.
- urllib (`cases-urllib.jsonl`, with the overlay): `m5` (`quote`, `quote(safe="")`, `quote_plus` on 5 inputs, with
  spaces, `/`, `?`, `&` and non-ASCII text): ok, the same as CPython. `m8` (`urlencode`): reject, see Open.
- E208 `__missing__` cases: 6 ok as before.
- Regression (779 cases): 0 status changes and 0 changed differences against E208.

## Open

- `urlencode`: `query = query.items()` changes the type of a variable (Dict to a generator of tuples), the same pattern
  as `quote`.
- `bytes.decode(encoding, 'replace')` and `str.encode` with another encoding than UTF-8.
