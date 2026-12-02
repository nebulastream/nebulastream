# Codon overlays for pure-Python libraries

Codon UDFs can import pure-Python libraries, e.g. CPython's standard library, from the directories in
its option `LIBRARY_PATHS` (`CREATE FUNCTION ... SET ('/usr/lib/python3.14' AS LIBRARY_PATHS)`). Most library code compiles as it is; missing Python features are fixed in the Codon fork.
An overlay is the last resort, for code that is native in CPython or that does not fit Codon's static types (for
example an object whose method is replaced per object).

The option `OVERLAY_PATHS` (':'-separated) names overlay directories. When Codon loads a library module, NES looks
for a file at the same path relative to an overlay directory, e.g. `cpython-3.14/ipaddress.py` for
`/usr/lib/python3.14/ipaddress.py`. Codon merges its top-level statements into the module before type checking:

- A definition (`def`, `class`, assignment to a name, `import`) replaces the module's first statement that binds the
  same name, in its place, so the order of module initialization stays.
- `__nes_remove__ = ["name", ...]` removes the module's statements that bind these names (e.g. an import of a C
  module).
- A class decorated with `@__nes_patch__` replaces or adds single members (methods, class variables) of the module's
  class of that name; the rest of the class stays.
- Other statements are appended to the module.

Each overlay file states at its top why it exists. An overlay follows one CPython version (the directory name).

| Overlay | Reason |
|---|---|
| `cpython-3.14/ipaddress.py` | `IPv4Network`/`IPv6Network.__init__` replace the method `hosts` per object with callables of different types; `_make_netmask` caches in a dict whose keys are ints or strs; `_split_addr_prefix` rebinds a str parameter to a list and returns a list or a tuple; `IPv6Address._scope_id` is None from one constructor call and a str from another; IPv6 values need 128-bit integers: `IPv6Address` works below 2**63 and raises OverflowError above, `IPv6Network` raises OverflowError, `_IPv6Constants` holds no networks |
| `cpython-3.14/urllib/parse.py` | `_fix_result_transcoding` stores classes in class attributes, which `encode` and `decode` of the result classes call; `_check_bracketed_host` uses `ipaddress.ip_address`, which returns an `IPv4Address` or an `IPv6Address`, and validates IPv6 text without its 128-bit value |

`test/check.sh BUILD_DIR` checks the merge (removal, replacement, class patch, appended definition).
