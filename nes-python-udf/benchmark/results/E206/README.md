# E206 Codon fork: lazy None initialization, union conversions (urllib.parse coverage)

The ID E206 is provisional: the shared log was not reachable when this was committed.

Goal: compile the urllib.parse UDFs of the real-UDF corpus. Before this, 4 of 9 compiled (CPython 3.14's library with
the overlays). The 5 others stopped at `_hextobyte = None`, a module global that `_unquote_impl` fills at its first call.

## Codon fork commits (ls-1801/codon, branch nebulastream; also branch ls/pending-static-if)

| Commit | Change |
|---|---|
| f59afd05 | An `if` whose condition waits for `x is None` (x: Optional[T], T unknown) types both branches, so `if x is None: x = {}` binds T. Before, T got NoneType and the assignment failed. |
| b3bb9ee9 | A module global `X = None` that a function declares `global X` keeps T unbound at the end of the import. The function that assigns X binds T. NoneType is the default at the end of the outermost top level, or in a function that cannot finish otherwise. |
| ffe442bf | `Union._new` of a union value stores the data of its current member. Before, it stored the whole union in the narrower union: a segfault (`def g(x: bytes | bytearray | str) -> bytes | bytearray: return x`). |
| 6c26a6ee | An `Optional[T]` argument for a union parameter with a member T is unwrapped, then made into the union (`_unquote_impl(m[1])`). |

Port codon-compiler: REF 6c26a6ee, port-version 52.

## Runners

Built with the fast loop (vcpkg buildtree sources, `ninja codonc`, libcodonc.a swapped into
cmake-build-relwithdebinfo-libstdcxx-none, `nes-python-udf-runner` relinked), copied to /tmp/psi-runners:

- old: Codon c55b175 (port 51)
- new: + f59afd05
- global: + b3bb9ee9 (with debug prints behind NES_LAZY_DEBUG, removed before the commit)
- union: + ffe442bf + 6c26a6ee (same debug prints)
- unionnolazy: f59afd05 + ffe442bf + 6c26a6ee, without b3bb9ee9

Commands: `codon_diff.py --build <runner dir> --library-path fuzz/pylib --library-path /usr/lib/python3.14
--overlay-path nes-python-udf/codon-overlays/cpython-3.14 CASES`, and `fuzz/regression.sh <runner dir> psi-<runner>
<dir>` on CPUs 8-15. `compare_regression.py DIR psi-old psi-<runner>` compares status and difference per case.

## Results

Regression (779 cases): new, global and union have 0 status changes against old outside urllib, and 0 changed
differences. Median time per case 3.2-3.4 s for all runners.

urllib.parse UDFs (9):

| UDF | old | union |
|---|---|---|
| w3c_referrer_domain, w3c_traffic_type, viraltexts_make_url, redshift_periscope_url_domain | ok | ok |
| redshift_periscope_url_param | reject | diff: `bytes.decode(..., 'replace')` raises (Codon supports only strict) |
| redshift_aws_f_parse_url_query_string | reject | crash (SIGSEGV), see open bug 1 |
| dbmdz_parse_facebook_links | reject | reject: `'List[str]' does not match expected type 'str'` (UDF line 21) |
| kubeflow_extract_domains | reject | reject: json `Value` has no `decode` (wrapper passes a json value) |
| redshift_aws_f_parse_url | reject | reject: `getattr(parsed, part)` with a run-time name |

Cases (cases/, results in cases-*.jsonl): g1 local and global lazy initialization, g2 global edge cases, g4-g7 union
conversions, g8-g14 the reduction of open bug 1.

Global edge cases (g2): conflicting types (`int` in one function, `str` in another) give a type error; a function
that reads the global before the function that assigns it is typed gives NoneType (reject); module code that reads
the global (`_seen = _c is None`) is rejected as before.

## Open bugs found (not fixed)

1. Pre-existing, also with Codon c55b175: a UDF module that imports urllib.parse and has a `Dict[str, str]` gives
   corrupt strings ("invalid UTF-8") or a SIGSEGV, also without a call into urllib.parse (cases g13 z6, g12, g10 t3).
   Imports of re, ipaddress, collections, and module-level dicts do not do this (g14). An Undo recording
   (/data-ssd/lukas/undo-rec/qsl-dict.undo) shows no stack in the JIT code. Next step: bisect the top-level code of
   urllib.parse.
2. `bytes(x)` for x: Union[bytearray, bytes] extracts bytearray: "invalid union getter for type 'bytearray'"
   (`unquote_to_bytes`, g8 p4).
3. `bytes.decode(encoding, 'replace')` is not supported.
4. An `Optional[T]` argument for an `Optional[Union[...]]` parameter does not match (g7 o3).
