# E207: urllib.parse with a Dict[str, str] corrupts strings (cause and fix)

The ID E207 is provisional: the shared log was not reachable when this was committed.

Fork ls-1801/codon, branch nebulastream at 282d6fae (on top of 6c26a6ee, E206). Port codon-compiler port-version 53.

## Cause

A delta debugging run over the 117 top-level statements of urllib/parse.py (`ddmin_urllib.py`, case E206 g13 z6) left
17 statements (`urllib_parse_minimal.py`). 16 of them only satisfy the overlay. The cause is `class _Quoter(dict)`.
A module with only this class shows the bug (`cases/sub_r2.py`):

    class Q(dict):
        def __init__(self, safe):
            self.safe = safe
    def f(s):
        d = {"a": "b"}
        return str(len(d))

- `parseBaseClasses` marks a base class as RTTI (polymorphic). A polymorphic type has a different object layout.
- The persistent stdlib base compiled `Dict[str, str]` (for `os.EnvMap`) before, without RTTI. The UDF cell compiles new
  `Dict[str, str]` functions with the RTTI layout, and they use objects from the base `__new__`.
- LLVM finds undefined behavior on the normal path and removes it. Only the throw of the input UTF-8 check stays, so
  every row gives "invalid UTF-8". Other cases give SIGSEGV.
- Only `Dict[str, str]` was affected: it is the only dict type in the base. `Dict[str, int]` and `Dict[int, int]` worked.
- Upstream Codon rejects this case in JIT mode ("cannot inherit from a non-RTTI class defined in previous cell"). The
  check did not fire: NES loads the stdlib while jitCell is 0, the number of the first UDF cell.

## Fix (282d6fae)

- In Python files, a base class without RTTI from the stdlib or an earlier cell is inherited statically (as
  `Static[...]`). The base class does not change. The subclass is not a subtype of the base: `dict.__init__(self)` in a
  subclass is rejected (`sub_v7`).
- An `__init__` of such a subclass that calls no `__init__` of a base gets `super().__init__()` first. CPython creates
  the empty container in `dict.__new__`. Without this, `Q(3)` used uninitialized dict fields (crash, `sub_u1`) or list
  fields (wrong output, `sub_u4`).
- Stdlib classes have jitCell -1, also for the upstream check.

## Results

Runner: fork 282d6fae built with the fast loop (buildtree 73493c25a2-bb479aca3e, `ninja codonc`, libcodonc.a swapped
into cmake-build-relwithdebinfo-libstdcxx-none, `nes-python-udf-runner` relinked).

- `cases/` (23 reduced cases, `cases-static.jsonl`): 18 ok, 5 reject. The rejects are type limits: the key and value
  types of `class Q(dict)` default to NoneType when the UDF does not set them (`sub_u2`, `sub_u3`, `sub_w1`, `sub_w2`),
  and `sub_v7` (see above). Before the fix (6c26a6ee, direct runner calls): r1-r5, q1, s6 "invalid UTF-8", s3 SIGSEGV,
  u1/v1 SIGSEGV or reject, u4 reject.
- E206 groups g10-g14 (27 cases, `e206-cases-g10-g14-static.jsonl`): 25 ok, 2 diff. All 13 corruption cases are ok.
  The diffs: `bytes.decode(..., 'replace')` (t7), and t2 prints type names.
- Regression (779 cases, `regression-static-*.jsonl`, compared with E206 `regression-union-*` by
  `../E206/compare_regression.py`): 0 status changes and 0 changed differences outside urllib.
  urllib: redshift_aws_f_parse_url_query_string crash -> diff. The two urllib diffs are only `bytes.decode('replace')`.

## Open

- `bytes.decode(encoding, 'replace')`: Codon supports only strict UTF-8. It blocks the two urllib diffs.
- Codon dicts do not call `__missing__`; `_Quoter` (urllib `quote`) depends on it.
