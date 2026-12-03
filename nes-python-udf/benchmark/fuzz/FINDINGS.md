# Codon vs CPython: differential test findings

Harness: `codon_diff.py` (cases with a signature header, run in CPython and with `nes-python-udf-runner`). Codon cases
compile with PYTHON_COMPAT (`--python-compat 1`, the default); `--python-compat 0` gives Codon's C numerics.
Campaign 1 used `NES_CODON_PY_NUMERICS=1`, which PYTHON_COMPAT replaced.
Repros: `repros/`, one minimized case per finding. Run them all with:

```bash
python3 nes-python-udf/benchmark/fuzz/codon_diff.py nes-python-udf/benchmark/fuzz/repros --results /tmp/repros.jsonl
```

## Campaign 1 (2026-11-22, commits 271896acf3 to 5ed275defa)

Inputs: 222 builtin expressions (`gen_builtins.py`, E84) and 80 UDF programs that two subagents wrote (text; numbers,
control flow and containers). All runs use `NES_CODON_PY_NUMERICS=1` unless a row says otherwise.

### Crashes and hangs (a worker stops or never returns)

Fixed on 2026-11-23 in the Codon fork (branch nes-python-compat) and in NES; the last column names the fork commit.

| Repro | Expression | Codon | Numerics | Fixed |
|---|---|---|---|---|
| min_int_floordiv_zero.py | `a // 0` (int); smallest int `// -1` | SIGFPE | C only; both | 7164a15 |
| min_bin_negative.py | `bin(-5)`, `hex`, `oct` | never returns: `_int_format` loops on `b //= base` | Python only | 641f329 |
| min_hash_nan.py | `len({float('nan')})`, NaN as a dict key | never returns: `float.__hash__` loops on the NaN mantissa | C | d2796f3 |
| min_float_hash.py | `hash(x)` of any float, float set or dict keys | ZeroDivisionError from `1.0 / 0.0` in `float.__hash__` | Python only | d2796f3 |
| min_gen_list_twice.py | `list(g); list(g)` on one generator | SIGSEGV | both | ae5373a |
| min_dict_unpack_crash.py | `{**d, "x": 0}` | compiler abort (SIGABRT) | both | 9dd43c0 |

### Wrong values

| Area | Repro or expression | CPython | Codon |
|---|---|---|---|
| int division | `a // b`, `a % b` with a negative operand (C numerics) | floor | truncation |
| float to str (fixed: NES `seq_str_float`) | `str(x)`, `repr(x)`, f-strings without a spec, json.dumps | `0.0`, `0.3333333333333333` | `0`, `0.333333` (%g) |
| format specs | `f'{n:,}'`, `f'{x:,.2f}'`, `f'{n:08d}'`, `f'{x:10.4}'` | grouping, zero fill, `g` default | no grouping, space fill, other default |
| format specs | `f'{x:5.1f}%'` with inf | `  inf%` | `inf  %` |
| round | `round(2.675, 2)`, `round(0.5)` | 2.67, 0 (correctly rounded, half even) | 2.68, 1 |
| round | `round(n)` on an int | int | float |
| powers | `10 ** -1`, `0 ** -1`, `pow(3, -1, 7)` | 0.1, ZeroDivisionError, 5 | 0, inf, error |
| int and float | `float(n) == n` for 2**53+1; `n / 7` for large n | False; correctly rounded | True; 1 ulp off |
| NaN | `x in [x]` (fixed with PYTHON_COMPAT, 3b8c3a9), `(x,) == (x,)`, `min(x, nan)`, `max(nan, 0.0)` | identity first | IEEE compare only |
| closures | `[lambda: k for k in range(3)][0]()` | 2 (late binding) | 0 |
| hash | `hash(-1) == hash(-2)` | True | False |
| int() and float() parse | `int('+7')`, `int('1_000')`, `int('0', 0)`; `float('0x1f')` | values; ValueError | ValueError; 31 |
| str literals | `"\U0001f600"`, `"\N{...}"` | the character | the escape text |
| re | zero-width matches: `re.sub(r'$', ...)`, `re.sub(r'(?=\d)', ...)`, `re.findall(r'\b', ...)` | one match per position | extra matches |
| re | `re.findall` with one group | the group | the whole match |
| re | `re.findall(r'(a)(b)?', 'a')` | `('a', '')` | IndexError |
| re | `re.VERBOSE`; `(?i)` with `İ`, `ı`; `re.escape` | as Python | ignored; no match; escapes every non-alphanumeric |
| json | duplicate keys; `[2.0]`; `1e400`, `NaN`; lone surrogates | last key wins; `[2.0]`; inf, nan; accepted | all keys kept; `[2]`; error; error |
| float errors (fixed with PYTHON_COMPAT, 3b8c3a9) | `x ** 2` overflow, `(-x) ** 0.5`, `math.fmod(inf, 3)`, `int(inf)` | OverflowError, complex, ValueError | inf, nan, nan, INT64_MIN |

### Clean areas

str case mappings and predicates (including the non-ASCII edge cases), strip/split/partition/find/replace/justify,
slicing, ord/chr, sorted with key and reverse (stable), set operations, dict order after deletes, try/except/else/finally,
the exception hierarchy, recursion, module-level state between rows, list slice assignment.

### Not supported (codon-reject)

`str.format`, `%` formatting, `format()`, f-string specs on str (`{s:>10}`), `{n:+d}`, `str.removeprefix/removesuffix`,
`dict.fromkeys`, `float.is_integer`, `round(x)` on a nullable float, `math` functions without a NES ABI entry (tan, atan,
atan2, sinh, tanh, asinh, erf, gamma, lgamma, log1p, expm1, hypot, ldexp), `re.split` with groups, `except (A, B) as e`,
bool arithmetic, heterogeneous lists, mutable default arguments, `tuple(list)`, user classes in sets or sorted with only
`__lt__`, `class E(ValueError): pass`, `math.comb/perm/isqrt/dist`, json.dumps keywords and mixed-type values.

## Codon and Numba findings by cause and fix location (2026-11-23)

Owner: where a fix goes. "Fork" is ls-1801/codon (Codon stdlib and compiler). "Codon plugin" is `codon-plugins/` (re on
RE2, json on simdjson, unicode, compat). "nes_numba_ext" is `numba/python/nes_numba_ext/`. "Numba" is upstream Numba
(we can override it from nes_numba_ext). "Design" means fixed-width values, which a fix cannot remove without a cost.

| # | Cause | Codon | Numba | Owner | Fix |
|---|---|---|---|---|---|
| 1 | Process-ending bugs | int `//` 0 SIGFPE (C numerics); bin/hex/oct hang and float hash error (Python numerics); NaN hash hang; generator consumed twice SIGSEGV; `{**d}` SIGABRT | `str(-2**63)` throws std::bad_alloc | Fork; nes_numba_ext or Numba | Fix each; highest priority |
| 2 | Float to str | `%g`: `0`, `0.333333` | `<object type:float64>` | Fork; nes_numba_ext | One shortest round-trip formatter in the NES runtime, called by both |
| 3 | Math and float errors do not raise | `x ** 2` overflow, `(-x) ** 0.5`, `fmod(inf)`, `int(inf)` | `log(0)`, `sqrt(-1)`, `exp(1000)` | Fork; nes_numba_ext | Check the domain and raise ValueError or OverflowError |
| 4 | Int and float mix | `10 ** -1` is 0; `float(n) == n` for 2**53+1; `n / 7` 1 ulp off; `round(n)` gives float | `10 ** -1` is 0; `float(n) == n` | Fork; Numba | Negative exponent gives float; exact int/float compare; correctly rounded int division |
| 5 | Integer `//` and `%` | truncation with C numerics | floor (correct) | Codon default | Make Python numerics the default: E83 cost 1.01x on UDFBench, 3.3x on a float `//` kernel |
| 6 | Rounding and format specs | `round(2.675, 2)`, half-even, `,` grouping, zero fill, `g` default | specs mostly not supported | Fork | Port CPython's float formatting (shares the formatter of row 2) |
| 7 | NaN identity in containers | `x in [x]`, `(x,) == (x,)` | same | Fork; Numba | Identity check before `==` |
| 8 | str and int parsing | `int('+7')`, `int('1_000')`, `int('0', 0)`, `float('0x1f')` | `int('٣٤')` raises (our `int(str)` overload) | Fork; nes_numba_ext | Follow CPython's grammar, including Unicode digits |
| 9 | str methods | clean | `split(None, maxsplit)`, `replace('', x)`, `chr(255)` | Numba | Override in nes_numba_ext |
| 10 | re | zero-width matches, `findall` with one group, `(a)(b)?`, VERBOSE, `re.escape` | not checked against re_ext yet (literal patterns only) | Codon plugin (RE2); nes_numba_ext | Python's empty-match rules in the plugin's loop |
| 11 | json | duplicate keys, `[2.0]` prints `[2]`, `1e400`/`NaN` rejected | not checked yet | Codon plugin; nes_numba_ext | Last key wins; float repr from row 2; accept the CPython extensions |
| 12 | Language details | late-binding closures, `hash(-1)`, `\U`/`\N{}` literals | n/a | Fork | Low priority, except the str literals |

Status 2026-11-23: rows 1 (Codon) and 2 (Codon) are fixed in both modes; rows 3 (Codon `**`, `int(float)`, `fmod`) and 7
(lists) are fixed with PYTHON_COMPAT; row 5 is PYTHON_COMPAT. The other rows are documented in
`docs/design/20260708_Scalar_UDF_Support.md` (Extension — Python compatibility of INLINE UDFs), as are the Numba
limitations.

Rows 2, 3, 6 and 7 come back in both compilers. A fix in a shared C helper (float formatting, the math domain checks)
serves both. Rows 4 and 5 are partly design: an exact fix costs time on every operation, so measure each as E83 did.

## The same cases in Numba, LPython and Babelfish (E85, 2026-11-22, commit 35c1eec406)

`codon_diff.py --compiler` runs a case in Numba (nes-python-udf-runner), LPython 0.22.0 (`lpython_driver.c`, the
harness adds the types from the header) and Babelfish (`FuzzCaseRunner` in the Babelfish port, GraalPy 25 in the query
engine). Cases: 222 builtins, 31 repros, 80 UDF programs (`programs/`). Codon uses Python numerics.
Results: `results/E85-diff-*.jsonl`. Summary: `compare_targets.py results/E85-diff-{codon,numba,lpython,babelfish}.jsonl`.

| Group | Target | ok | diff | reject | crash | timeout |
|---|---|---|---|---|---|---|
| builtins (222) | Codon | 158 | 34 | 27 | 0 | 3 |
| builtins | Numba | 129 | 43 | 50 | 0 | 0 |
| builtins | LPython | 15 | 55 | 152 | 0 | 0 |
| builtins | Babelfish | 200 | 22 | 0 | 0 | 0 |
| repros (31) | Codon | 0 | 28 | 0 | 2 | 1 |
| repros | Numba | 6 | 11 | 14 | 0 | 0 |
| repros | LPython | 0 | 0 | 31 | 0 | 0 |
| repros | Babelfish | 30 | 1 | 0 | 0 | 0 |
| programs (80) | Codon | 25 | 47 | 7 | 1 | 0 |
| programs | Numba | 3 | 5 | 72 | 0 | 0 |
| programs | LPython | 0 | 0 | 80 | 0 | 0 |
| programs | Babelfish | 68 | 12 | 0 | 0 | 0 |

The Codon repros differ by construction. A repro of Codon that another target runs equal to CPython shows that the
difference is Codon's own.

### Numba
- Rejects 72 of 80 programs (untyped containers, str methods, json and re are not in nopython mode).
- `str(float)` and `repr(float)` give `<object type:float64>`; a list as str gives `<object type:list(int64)...>`.
- `s.split(None, maxsplit)` ignores maxsplit; `s.replace('', x)` and `s.replace(t, x)` with an empty `t` insert twice.
- math functions do not raise: `math.log(0)` is -inf, `math.sqrt(-1)` is nan, `math.exp(1000)` is inf.
- `int('٣٤')` (non-ASCII digits) raises; `chr(255)` gives an invalid character.
- `10 ** -1` is 0, NaN identity in containers is lost, `float(n) == n` is True for 2**53+1 (as in Codon).
- `str(-2**63)` throws std::bad_alloc out of the UDF and ends the process (repros/min_numba_str_int64_min.py).

### LPython
- Rejects all 80 programs and all repros: every local needs a type, no try/except, no re or json, i32 literals do not
  mix with i64.
- Strings are bytes: indexing, slicing and reversing split UTF-8 sequences; case mappings and `is*` predicates are
  ASCII-only; `s + t` and `bool(s)` stop at a NUL byte.
- `strip`, `split` and `join` end the process on some inputs (an empty string).
- Integer `//` of large values goes through double (`n // 7` is off by 6); float `%` and `//` are wrong for large values.
- `str(float)` prints `%f` (`0.000000`); math functions do not raise; `abs(-0.0)` is -0.0.

### Babelfish (GraalPy 25)
- Runs every case. Most differences are GraalPy's own; a string with a NUL byte ends at the NUL in Babelfish's Text
  (`known-babelfish-text-ends-at-nul`).
- Unicode: `'ǅungla'.title()` is `ǅUngla`; `swapcase` gives final sigma `ς`; `splitlines` does not split at
  `\x1c`-`\x1e`; `json.loads` of a lone surrogate gives an empty string.
- Floats: `repr(5e-324)` is `4.9e-324`; `x // 0.3` is off by one (-4115 for -1234.5); `divmod(inf, 1.5)` is (inf, nan);
  `round(-45.9, -2)` is 0.0, not -0.0; `math.log(0, 3)` is -inf without an error; `math.frexp(nan)[1]` is -1.
- math functions differ from CPython by 1 ulp (log10, sin, erf, asinh, atan2, hypot and more).
- The recursion limit is lower (RecursionError where CPython returns).

## The same cases in PyPy (E86, 2026-11-23, commit ebaa7360f6)

`--compiler PyPy` runs the reference child of the harness in PyPy 7.3.20 (Python 3.11, `/usr/bin/pypy3`), the interpreter
of the out-of-process UDF experiments E19 to E59. The reference is CPython 3.14. Results: `results/E86-diff-pypy.jsonl`.

| Group | ok | diff | reject | crash | timeout |
|---|---|---|---|---|---|
| builtins (222) | 202 | 20 | 0 | 0 | 0 |
| repros (32) | 27 | 0 | 5 | 0 | 0 |
| programs (80) | 69 | 11 | 0 | 0 | 0 |

- `str.split()` without a separator does not split at `\x1c`-`\x1f`, but `'\x1c'.isspace()` is True. This one cause gives
  most of the differences (11 builtins, 8 programs).
- `s.count('')` counts UTF-8 bytes: `'Ångström'.count('')` is 11, CPython gives 9.
- `'%.3f' % x` for x of 1e50 or more gives the `%g` form (`1e+308`), as Python 2 did; `f'{x:.3f}'` is correct.
- `round(-0.0, 2)` and `math.gamma` of a large negative non-integer give 0.0, not -0.0.
- `x ** 2` overflow gives inf, not OverflowError.
- `math.log2` and `math.erf` differ by 1 ulp.
- `json.loads` of invalid non-ASCII input (`'٣٤'`) makes an error message with a lone UTF-8 byte. Formatting that error
  raises SystemError (an RPython CheckError), and the process ends. The 5 JSON repros are rejects for this reason.
- Python version: `re.subn(r'\B', '.', '')` matches once in CPython 3.14 and not in 3.11 (a 3.14 change, not PyPy's).

## Codon with PYTHON_COMPAT after the fixes (E88, 2026-11-23, Codon fork 3b8c3a9)

Same cases as E85 (repros now 34). `results/E88-diff-codon-compat.jsonl`.

| Group | ok | diff | reject | crash | timeout | E85 (ok, diff, reject, crash, timeout) |
|---|---|---|---|---|---|---|
| builtins (222) | 170 | 25 | 27 | 0 | 0 | 158, 34, 27, 0, 3 |
| repros (34) | 9 | 25 | 0 | 0 | 0 | 0, 28, 0, 2, 1 (31 repros) |
| programs (80) | 33 | 40 | 7 | 0 | 0 | 25, 47, 7, 1, 0 |

## Real UDFs in Codon (E89, 2026-11-23, Codon fork 3b8c3a9, PYTHON_COMPAT)

The 258 real-UDF cases (`nes-systests/udf/pyudfs/real_udfs`, realistic rows only): 220 have a CPython reference (the
other 38 need packages the system Python lacks). All 210 standard-library cases pass as EXECUTION OUT_OF_PROCESS
(`RealUdfsOutOfProcess.test`). Codon: 100 equal to CPython, 9 differ, 110 do not compile, 1 crash.
`results/E89-real-udfs-codon.jsonl`.

| Group | ok | diff | reject | crash |
|---|---|---|---|---|
| literature | 36 | 0 | 27 | 0 |
| github_spark | 28 | 7 | 31 | 1 |
| databases | 16 | 1 | 35 | 0 |
| streaming | 20 | 1 | 17 | 0 |

Not compiled (110), by first error:

| Cases | Cause | Examples |
|---|---|---|
| 37 | module not in Codon: urllib.parse 9, unicodedata 5, base64 5, hashlib 3, logging 3, struct 2, difflib, argparse, xml.etree, and the packages pandas, scipy, thefuzz, ua_parser, dateutil | |
| 16 | a name with several types (dynamic typing: a variable or return of int and str, Optional) | Tuplex Zillow, flights, logs, TPC-H Q19 |
| 16 | cannot typecheck a lambda or `self` without annotations | Babelfish lambdas `lambda rec, ctx: ...` |
| 13 | missing attribute: `str.format` 2, `datetime.strptime`, indexing a `map()` result, `json.Value.pop`, slicing a `json.Value` | |
| 7 | NES rejects an import inside a function | kubeflow, Redshift json_array_*, mysql_year* |
| 6 | missing name: `string.capwords`, `time.strftime`/`strptime`, `typing.AnyStr`, `datetime.timezone` | |
| 3 | syntax error in the token parser | tuplex_logs_parse_with_regex, trivadis_ball_possession, redshift_aws_f_format_number |
| 2 | unbound method call `str.title(x)`, `str.upper(x)` | |
| 2 | name not defined: lazy annotation `Column`, `eval` | |
| 1 each | `%` formatting, `math.atan2` (no NES ABI entry), `print` (seq_print_full), numpy on json.Value, `int + str` (a real bug) | |

Different results (9) and crash (1):
- f-string specs: `{x:,.2f}` (no grouping), `{n:06d}` (no zero fill).
- `re.findall` with one group gives the whole match (2 cases).
- `json.loads('NaN')`, `float('1_000.5')`, `datetime.fromisoformat` with an offset.
- `optional unpack failed` (tlhop_process_lang).
- A parameter named `str` shadows the type (repros/min_param_named_str.py).
- SIGSEGV on `(x and float(x)) / 2.0` with an Optional x (repros/min_and_optional_crash.py).

## Codon bug fixes for real UDFs (E90, 2026-11-23, Codon fork cd4d924)

Fixes (fork commits 1f54ebc to cd4d924, NES 65cadfbf96 and 4385d73730):
- Crash (SIGSEGV) when the persistent compiler removed the IR types of a UDF with two types of one name (any Union).
- `x or y` / `x and y` with an Optional operand built a Union with an Optional member: wrong values and "invalid
  union call" (`name or "-"`, `d.get(k) or "-"`, `(x and float(x)) / 100`).
- A variable named `str`, `int` or `float` was the class in attribute access (`str.split(sep)` split `sep`), and
  f-strings called a user variable named `str` or `repr`.
- The token parser rejected a keyword directly followed by `(` (`if(x):`, `return(x)`, `raise(e)`, `while(...)`).
- A bare lambda statement did not type check; unpacking a generator (`a, b = map(...)`) and `x in generator` /
  `x in d.keys()` did not compile.
- NES: `seq_str_str` (format spec on a str) and the libm functions of `math` (tan, atan2, asin, sinh, erf, hypot, ...)
  were not allowed.

Results (`results/E90-*.jsonl`): real UDFs 117 ok, 8 diff, 95 reject, 0 crash (E89: 100, 9, 110, 1); differential
cases 230 ok, 96 diff, 17 reject of 343 (E88: 212, 90, 34 of 336). No case that was ok before fails now.

Known, not fixed: a class with inferred fields used as an annotation of another class's `__init__` parameter
(`class D: def __init__(self, v: str): self.v = v` and `class Rec: def __init__(self, d: D): self.d = d`) cannot be type
checked: Codon makes D generic over its inferred fields. Declaring the fields (`v: str`) avoids it. A Union with an
Optional member is still broken when a UDF writes it explicitly.

## Second batch of bug fixes (E91, 2026-11-23, Codon fork 9256f72)

Fixes (fork 0fceea3 to 9256f72; NES c20b3c9032, 38f0020336, 8e7a7705c1, a310b201fa):
- `str * n` with `n < 0` allocated a negative size and ended the worker (fork and NES unicode plugin).
- `d.get(k, None)` raised "optional unpack failed", also for a present key.
- A function that returns an int and a float (`return 1` and `return 1 - d / m`) did not compile; it now returns float.
- re plugin: an empty match was taken twice (`re.sub(r"$", "<", "a")` gave `a<<`); `findall` with one group gave whole
  matches; `"|".join(re.split(...))` did not compile.
- `int()` and `float()` of a str: `+7`, `1_000`, Unicode digits and spaces, `float("1e400")`; `float("0x1f")` was accepted.
- Format specs: the zero flag (`{n:06d}`), `,` grouping, and a spec starting with a sign (`{n:+d}`, a syntax error).

Results (`results/E91-*.jsonl`): real UDFs 125 ok, 2 diff, 93 reject (E90: 117, 8, 95); differential cases 252 ok,
80 diff, 15 reject of 347 (E90: 230, 96, 17 of 343).

Changes in three differential cases that were ok by chance: `findall` with more than one group now raises
NotImplementedError (it gave whole matches; Python gives tuples, a type that depends on the pattern), so c07 and c31
differ; `re.split` gives "" for a group that did not take part in the match (Python: None), so c15 differs.

Known, not fixed: rebinding a str variable to None (`t = s; t = None`) fails at run time (the variable's type is fixed
at its first assignment); `d.get(k, opt)` with an Optional variable as default; a return annotation that the body does
not follow (`-> int` returning a float); format specs `_` grouping, `%` type and a precision without a type
(`{x:10.4}`); `$` before a trailing newline, `re.VERBOSE`, `(?i)` with `İ`; json `NaN`/`Infinity`/`1e400`.

## CPython's pure-Python library in Codon UDFs (2026-11-23, experiment)

NES_CODON_PYTHON_PATH (':'-separated) adds pure-Python libraries, e.g. CPython's stdlib, as the last import paths of
Codon UDFs: Codon's stdlib and the NES plugins come first, a library module fills in what they lack. In such modules,
imports are not implicitly relative (Python 3), and NES's compat import (bytes, bytearray, frozenset) is prepended as in
UDF modules. Off unless the variable is set.

Blockers met while compiling `urllib.parse` for the real UDF redshift_periscope_url_domain (a scratch copy of the module
was patched past each one to find the next). Every top-level statement of the module must compile, also those the UDF
does not use.

| # | Blocker | Status / root-fix cost |
|---|---|---|
| 0 | `def f(a, *, b)`, `def f(a, /, b)` | fixed (fork 0bbf260) |
| 1 | a nested def of the same name in both branches of an if/else (scoping: cannot bind) | fixed (fork 8c4be42) when the condition is static, as `isinstance(qs, str)` here |
| 2 | `import types`: `try: from _types import *` (C module) with an introspection fallback | fixed: try-import fallback (fork 683b2fd), Codon `types` module (3c7b9a1) |
| 3 | `import warnings`: `_py_warnings` (registry, filters, class tricks) | shim (warn as a no-op or log): small |
| 4 | `import ipaddress`: `@functools.total_ordering` class decorator | fixed (fork 39010f8); ipaddress itself not tried yet |
| 5 | `namedtuple('X', 'a b')`: compiler crash on the string form | fixed (fork 465e7e2) |
| 6 | `X.__doc__ = ...` | fixed (fork abc8b30) |
| 7 | `class R(_NamedTupleBase, _Mixin)`: reference class from a tuple class | fixed (fork 8f558f0) |
| 8 | a class with inferred fields as a base class: unbound generics, compiler assertion | partly fixed: fields typed from the annotated `__init__` parameters (fork 5506259); else an error, not an assertion (5d33e3f) |
| 9 | `_fix_result_transcoding`: class attributes assigned from outside at import time | fixed for module-level `C.attr = x` (fork 5cbdf87) |
| 10 | `bytes` not defined in library modules | fixed in NES (compat import also for library modules) |
| 11 | `bytes(frozenset(b'...'))`: NES compat bytes iterates as str, not int | compat bytes as Python's: medium |
| ... | not reached yet: `_coerce_args` (str/bytes), `Quoter(defaultdict)` with `__missing__` (`functools.lru_cache` is in fork 39010f8) | unknown |

With fork 7145bd8, the unmodified CPython `urllib.parse` stops at blocker 1, and the scratch copy at blocker 11. With
fork 8c4be42, it stops at blocker 2: `types.py` reads `_f.__code__` to get CodeType. With fork 3c7b9a1, it stops in
`ipaddress` at `@classmethod` (line 427), which Codon does not define. With fork ca24f9f, it stops in `ipaddress` at
`from functools import cached_property` (line 754). With fork a6d0811, it stops at blocker 9: `_BaseNetwork._constants =
_BaseConstants` (line 1131), a class attribute assigned from outside the class. With fork 5f95c6f, it stops in
`ipaddress` at `'%s has host bits set' % self` (line 1541): printf-style `%` formatting of an object. With fork
60e11b1, it stops at `ipaddress.py:414`: a method of `_IPAddressBase` reads `self.version`, which only subclasses define. With
fork a855d46, it stops at `ipaddress.py:1547`: `self.hosts = self.__iter__` in one branch and a lambda in another
replace the method `hosts` per object with callables of different types (an overlay candidate). With fork 4179e11 and the
overlay `codon-overlays/cpython-3.14/ipaddress.py`, it stops at `'IPv4Address[NoneType]' does not match expected type
'IPv4Address[int]'`: the class infers its field `_ip`, and an instance whose field type is not inferred defaults to
NoneType.

## General Codon gaps (E92, 2026-11-23, Codon fork 7145bd8)

Fixes (fork 5506259 to 7145bd8), each with a repro in `repros/`:
- A namedtuple subclass with mixins (`class R(namedtuple(...), Mixin)`) is a tuple class with the namedtuple's fields;
  unpacking, indexing, `len`, `==` and `hash` work (`min_namedtuple_subclass_*`).
- The repr of a named class is `Name(x=1, y='a')` as in Python, not `(x: 1, y: 'a')` (`min_namedtuple_repr`).
- `from dataclasses import dataclass`, `@dataclasses.dataclass`; a dataclass has repr and `==` by default; `frozen`,
  `unsafe_hash`, `slots`, `match_args` are accepted (`min_dataclass`).
- `@functools.total_ordering` (compile time); `functools.reduce`, `cache`, `lru_cache` (the function itself),
  `cmp_to_key` (`min_total_ordering`, `min_functools`).
- `try: import X` / `except ImportError:` picks the branch at compile time: the handler if a module is not found, else
  the body (`min_import_fallback*`). Adds ImportError and ModuleNotFoundError.
- A string annotation is a forward reference: `other: "V"`, `List["Node"]` (`min_forward_reference`).
- `a != b` without `__ne__` is `not (a == b)`; `==` of a reference class without `__eq__` is identity (`min_ne_from_eq`).
- Inferred class fields take the annotation of the `__init__` parameter (5506259); an unannotated class with inferred
  fields as a base class is an error, not a compiler assertion (5d33e3f).

Results (`results/E92-*.jsonl`, same cases as E91): real UDFs 130 ok, 2 diff, 88 reject (E91: 125, 2, 93; the five
are Babelfish UDFs with annotated `__init__` parameters); differential cases 252 ok, 80 diff, 15 reject, no change.

Known, not fixed: a nested def of the same name in both branches of an if (urllib.parse blocker 1). The import rule
applies only to a `try` body of imports; in a body with other statements, a missing module is still a compile-time
error.

## A function defined on several paths (E93, 2026-11-23, Codon fork 8c4be42)

Python code defines a nested function of the same name in both branches of an if (urllib.parse `parse_qsl`:
`_unquote` for str and for bytes). Scoping must treat the name as a variable that each path updates, and Codon did not
allow that for a def ("cannot bind ... to global or nonlocal name").

Fix: a name with two or more defs in one scope, one of them inside an if, loop, try or with, gets each def renamed to
`_nes_def_<name>_<n>` followed by `<name> = _nes_def_<name>_<n>`. A recursive call uses the new name. The type checker
keeps only the taken branch of a static condition, so the variable has one function type. The IR translation crashed on
such a variable also without the rewrite (`if isinstance(s, str): g = f else: g = h`): its declaration has no right
side, and an update stores a function, which has no IR value. Both are skipped now, because calls through the
variable resolve to the function at compile time. Repros: `min_conditional_def_static`, `min_conditional_def_recursive`,
`min_conditional_function_alias`.

Limit: two defs on paths that can both run (a condition known only at run time) are different types. This gives the
error "function 'f' is defined differently on two paths that can run" (`min_conditional_def_dynamic`).

Results (`results/E93-*.jsonl`, E92 cases plus the repros): real UDFs 130 ok, 2 diff, 88 reject; differential cases
252 ok, 80 diff, 15 reject. No change from E92.

## The types module and __class_getitem__ (E94, 2026-11-23, Codon fork 3c7b9a1)

- `stdlib/types.codon`: `FunctionType`, `LambdaType`, `GeneratorType` and `NoneType` are Codon types. `CodeType`,
  `SimpleNamespace`, `GenericAlias`, `MethodType`, `ModuleType` and the other names are empty placeholder classes, so a
  module that imports or mentions them compiles. `new_class`, `prepare_class`, `coroutine` and the other run-time class
  helpers are not provided. Codon's stdlib comes before NES_CODON_PYTHON_PATH, so this module replaces CPython's
  `types.py`, which cannot compile (it finds types through `_f.__code__`, `sys.implementation` and similar objects).
- A `__class_getitem__` class variable (`classmethod(types.GenericAlias)`, which allows `C[int]` in type hints) is
  removed in scoping. The class keeps its inferred fields (a class variable alone would stop the inference).
- Repros: `min_types_module`, `min_class_getitem`. `isinstance(None, types.NoneType)` is False in Codon: the literal
  `None` has the type `Optional[NoneType]`.

Results (`results/E94-*.jsonl`): real UDFs 130 ok, 2 diff, 88 reject; differential cases 252 ok, 80 diff, 15 reject;
all repros as in E93. No change.

Next urllib.parse blocker: `ipaddress` uses `@classmethod` (Codon has `@staticmethod` only).

## classmethod, and virtual calls in UDF classes (E95, 2026-11-23, Codon fork ca24f9f)

- `@classmethod` (fork 6184358): a static method whose first parameter (`cls`) is a type parameter. Access passes the
  class: `C.m(x)` is `C.m(C, x)`, `obj.m(x)` is `C.m(type(obj), x)`. `cls(...)` and `cls.attr` resolve at compile
  time, also in a subclass that inherits the method. Repros: `min_classmethod_*`.
- Virtual calls (fork c36bec7), a crash found on the way: a UDF class that overrides a method of its base class ended
  the worker with SIGSEGV at the first virtual call (`min_virtual_override`). Codon generates vtables and thunks only
  for the stdlib (`prepareVTables`, "TODO: add JIT compatibility"). NES's `_init_vtables` sized the vtable array for
  the stdlib's classes and did not set vtables of later classes, so the call read a slot past the end of the array
  (Undo: the slot was memory of a std::map). Now every JIT cell generates the missing thunks, and its top-level code
  grows the array and sets the vtables. Thunk generation is incremental across cells.
- Field inference (fork ca24f9f): a class with an untyped class variable (`PREFIX = "n="`) and fields assigned in
  `__init__` had no fields. Annotated items (fields, `ClassVar[...]`) still turn the inference off.

Results (`results/E95-*.jsonl`): real UDFs 130 ok, 2 diff, 88 reject; differential cases 252 ok, 80 diff, 15 reject;
repros as in E94 plus the 5 new ones ok. No change.

Next urllib.parse blocker: `ipaddress` imports `functools.cached_property`.

## functools.cached_property (E96, 2026-11-23, Codon fork a6d0811)

`@cached_property` and `@functools.cached_property` are read as `@property`: compiled objects have no `__dict__` to keep
the value, so the method runs at every access. The result is the same for a method that only computes from the
object's fields, as in `ipaddress` (`hostmask`, `broadcast_address`). Repro: `min_cached_property`.

Cost, measured with the `ipaddress` pattern (`benchmark/cached_property/cpbench_m.py`: `broadcast_address` reads
`hostmask`, each builds a new address object; 200,000 rows, runner `--rounds 7 --python-compat 1`, median ns per row):

| Function | Codon | CPython 3.14 |
|---|---|---|
| build the network only (`base`) | 19.5 | 842 |
| and read `broadcast_address` once (`once`) | 20.1 | 2,276 |
| and read it four times (`four`) | 19.3 | 2,566 |

In Codon, the recomputation costs nothing measurable: LLVM inlines the methods and removes the temporary objects. In
CPython, the first computation costs about 1.4 us and each cached read about 0.1 us.

Results (`results/E96-*.jsonl`): no change from E95; the new repro is ok.

## Class attributes (E97, 2026-11-23, Codon fork 5f95c6f)

- `C.attr = x` at module level, for an attribute that C does not declare (or only inherits), creates a class variable
  of C; subclasses that inherited the old entry get the new one (`min_class_attr_outside`). The value may be a class
  (`IPv4Network._constants = _IPv4Constants`); a class variable that holds a class crashed the IR translation also
  when declared in the class body (`min_class_var_type_alias`).
- Wrong results found on the way (existing Codon behavior, no error): Codon compiles an inherited method once, for the
  base class, so `self.attr` read the base's value also in a subclass with its own value, set in its body
  (`min_class_var_override`) or from outside (`min_class_attr_per_subclass`). Such a method is now copied into the
  subclass, as with `@extend`; calls through a base-class reference reach it by virtual dispatch
  (`min_class_attr_base_reference`). Only methods that read `self.attr` or `cls.attr` directly are copied, not those
  that reach it through another method.
- Fields from tuple targets: `self.a, self.b = ...` in `__init__` declares a and b (`min_tuple_target_fields`).
- Known, not fixed: a method call on `self` in `__init__` of a class with inferred fields fails, as the field types are
  not known yet (`min_init_self_call`).

Results (`results/E97-*.jsonl`): no change from E96; the 6 new repros ok, `min_init_self_call` rejected.

Next urllib.parse blocker: `'%s has host bits set' % self` in `ipaddress` (printf-style formatting of an object). The
real UDFs have more `%` rejects (E89 table: `'%05d'`, `'%d|%s'`, `'%.3f'`).

## printf-style formatting (E98, 2026-11-23, Codon fork 60e11b1)

`str % args` as Python's `str.__mod__` (in `stdlib/internal/format.codon`): conversions `d i u o x X e E f F g G c r s
a` and `%%`, flags `- + space # 0`, width, precision, mapping keys (`%(name)s` with a dict), a tuple of arguments of
different types (a static loop), and CPython's error messages. Integer conversions are built by hand (precision, sign,
`#` prefix, zero padding differ from `format()`); float conversions use `format()`. New builtin `ascii()`. Not
supported: `*` as width or precision, a namedtuple as the argument tuple. Repros: `min_printf_*`, `min_ascii`.

Known difference: `"%d" % 1e300` raises (Codon's int is 64 bits; `min_printf_floats`).

Cost: the format string is parsed at every call. `"%05d|%s" % (n, "x")` takes 406 ns per row, the same f-string 315 ns
(`benchmark/printf/pfbench_m.py`, 200,000 rows, runner `--rounds 7 --python-compat 1`, median). Parsing a literal
format string at compile time would remove most of the difference.

Results (`results/E98-*.jsonl`): real UDFs 131 ok, 2 diff, 87 reject (E97: 130, 2, 88; `tuplex_zillow_zipcode`);
differential cases 254 ok, 80 diff, 13 reject (E97: 252, 80, 15; b118, b119). No regressions.

## Abstract attributes, unannotated overrides, exception subclasses (E99, 2026-11-23, Codon fork a855d46)

- Abstract attributes (fork bdc0fcc): a base-class method that reads through `self` an attribute only subclasses have
  (a class variable of a mixin, as `version = 4` in `ipaddress._BaseV4`; a method; a property) is copied into each
  subclass that has it, and so is every inherited method that calls a copied one through `self`
  (`min_abstract_mixin_constants`, `min_abstract_method_property`).
- Unannotated overrides (fork 1526539): a method with an unannotated parameter (`def check(self, a)`) that a subclass
  overrides made every call of it fail to type-check: a virtual call passes the method to `RTTIType._thunk_dispatch`
  as a type parameter, which cannot have open parameter types. A call is now direct when no subclass of the
  receiver's class overrides the method (`min_generic_override_leaf`). A call through a base class whose subclass
  overrides it gives the error "... has parameters without type annotations: a call through 'Base' needs dynamic
  dispatch, which Codon supports only for annotated parameters" (`min_generic_override_base_call`).
- Exception subclasses (fork a855d46): `class MyError(ValueError): pass` got a generated `__init__` with every
  inherited field, so `MyError("msg")` failed (missing argument 'func'). A subclass without fields and `__init__` of
  its own now uses its base class's `__init__` (`min_exception_subclass`).
- Known, not fixed: a bound virtual method as a value (`call(Sub().f, n)`, `min_bound_virtual_method`).

Results (`results/E99-*.jsonl`): no change from E98; new repros as described.

## Overlays for library modules (E100, 2026-11-23, Codon fork 4179e11)

A last resort for library code that is native in CPython or does not fit Codon's types
(`nes-python-udf/codon-overlays/README.md`). `NES_CODON_PYTHON_OVERLAYS` names overlay directories; a file at the
same relative path as a library module is merged into it before type checking: a definition replaces the module's
statement of the same name in its place, `__nes_remove__` removes statements by name, a class with `@__nes_patch__`
replaces single members, other statements are appended. Fork: `IFilesystem::overlay_for` and the merge in
`transformNewImport`; NES: `PythonUdfFilesystem::overlay_for`. `codon-overlays/test/check.sh` checks the merge.

First overlay: `cpython-3.14/ipaddress.py`. `IPv4Network`/`IPv6Network.__init__` assign `self.hosts` per object (a
bound method or a lambda); the overlay leaves `hosts` alone in `__init__`, and `hosts` handles one- and two-address
networks itself.

Results (`results/E100-*.jsonl`, without overlays set): no change from E99.

## Virtual calls on generic classes, raise hang (E103, 2026-11-23, Codon fork 86e3de8)

- Virtual calls on generic classes (fork 939cd80): the method went to `RTTIType._thunk_dispatch` by its name,
  so the generics of a generic class (a class with inferred fields is generic) were unbound and defaulted to
  NoneType: `val[A[NoneType]]` for a receiver `A[int]` (`min_virtual_generic_class`; urllib.parse stopped here with
  `IPv4Address[NoneType]`). The method is now passed instantiated for the receiver.
- Compilation hang (fork 86e3de8): `raise` wraps its exception in `BaseException._set_header`; the check for an
  existing wrap failed after the first type-check round, so while the exception's type was open each round wrapped
  it again. The expression doubled per round (3,072, 6,144, 12,288 visits) and the compilation of urllib.parse did
  not end. Found with perf and gdb (busy in type checking at a fixed stack depth) and Codon's type-check log through
  a temporary NES hook (`[iter] IPv4Network.__init__` rounds). `raise` now wraps once (`min_raise_open_type`, which
  fails in 2 s with the known inference error of `min_init_self_call` instead of hanging).

Results (`results/E103-*.jsonl`): no change from E100. (E101 and E102 in the experiment log are HiPy experiments.)

Next urllib.parse blocker (with the ipaddress overlay): `IPv4Network`'s inferred fields `netmask` and `_prefixlen`
default to NoneType. They are assigned from `self._make_netmask(mask)`, which returns entries of the class variable
`_netmask_cache = {}`, an empty dict whose types come only from later assignments; a method call on `self` in
`__init__` with inferred fields is the known limit `min_init_self_call`.

## Methods called in __init__ of classes with inferred fields (E104, 2026-11-23, Codon fork ed59342)

- `self.x = self.parse(s)` in `__init__` of a class whose fields Codon infers (fork 07105d3): `__init__` may be
  realized while the field types are still open (Codon marks them pass-through), but the called method waited for
  them, and the type checker then defaulted them to NoneType (`min_init_self_call`, now ok). A method called in such
  an `__init__` on an object with pass-through unbounds may now be realized with them open as well.
- Not covered yet: a classmethod called there (through `self` or the class name: its `cls` is a function generic,
  which the call's argument handling does not let pass through, `min_init_classmethod_call`), and a plain function that
  takes `self` (`min_init_function_with_self`).
- `functools.cache`/`lru_cache` decorators are dropped at compile time (fork ed59342): applying them realized the method
  when the class was defined, before module-level code it needs had run (`ipaddress`: `@functools.lru_cache()` on
  `is_private`, which reads `IPv4Address._constants`, set after the class).
- Overlay `ipaddress.py`: `__init__` calls `_nes_make_netmask`, `_make_netmask` without its cache (keys of int and str
  do not fit one dict key type), as a static method.
- Build note: `codon_sync_build.sh` copied only files that differ from the pinned commit, so a reverted experiment stayed
  in the buildtree and caused a false regression (`min_virtual_generic_class`). It now syncs the source tree by
  checksum.

Results (`results/E104-*.jsonl`): no change from E103 except `min_init_self_call` (now ok).

Next urllib.parse blocker: the classmethod `_split_addr_prefix`, called through `self` in `IPv4Network.__init__`.

## Classmethods in __init__, super() by MRO, int.from_bytes, set methods (E107, 2026-11-24, Codon fork 760bf72)

All changes come from compiling `urllib.parse` (with `ipaddress`) unchanged, with the overlays.

- Classmethods and functions in the `__init__` that infers a class's fields (fork 760bf72): `self._split(s)`,
  `C._split(s)`, `split(self, s)` and `C.make(s)` (a classmethod that constructs `cls(s)`) defaulted the fields to
  NoneType (`min_init_classmethod_call`, `min_init_function_with_self`, now ok; `min_init_classmethod_by_name`). Such a
  callee is now realized with the open field types, as `__init__` is. A classmethod that calls another one through
  `cls` (`min_init_classmethod_calls_classmethod`) needed two more parts: the callee's type check does not default
  the open types, which belong to the `__init__` (found with debug output in the defaulting loop of `inferTypes`), and
  it reports its errors only once they are bound.
- `super().m` resolves to the first class in the MRO that defines `m` (`min_super_second_base`; before: always the
  first base). If that method reads an abstract attribute, it is copied into the class and runs with `self` of the
  class, as in Python (`min_super_abstract`; `ipaddress.IPv6Address.__str__`).
- Abstract readers (E99) also copy an inherited method that calls, through `self`, a method the class overrides; a
  builtin (`str(self)`, `repr(self)`, ...) or an operator on `self` counts as a call of its dunder method
  (`min_abstract_via_builtin`, `min_inherited_calls_override`).
- `__name__` of a class with inferred fields is its name (`Hex`), not `Hex[int]`.
- Set methods take any iterable (fork 096bbfd, `min_set_methods_iterable`).
- `int.from_bytes` and `int.to_bytes` (NES compat plugin, with its `bytes` class; `min_int_from_to_bytes`). A Codon int
  has 64 bits: a value that needs more (an IPv6 address) raises OverflowError instead of a wrong value.
- Known, not fixed: a method of a base class with inferred fields that reads an abstract attribute
  (`min_abstract_generic_base`: "'type[Base[T_n]]' does not match expected type 'type[Base[T_n]]'").
- Overlays: `ipaddress._split_addr_prefix` and `IPv6Address._scope_id` as `Optional[str]` (see the README);
  `urllib/parse.py`: `_fix_result_transcoding` as module-level assignments.

Results (`results/E107-*.jsonl`): real UDFs and differential cases unchanged from E104 (131 ok, 254 ok); repros:
`min_init_classmethod_call` and `min_init_function_with_self` now ok, new repros as described.

`ipaddress` now compiles completely. Next urllib.parse blocker: `b'...'` literals are str in Codon, so
`frozenset(b'ABC...')` holds characters, where Python holds ints, and `bytes(_ALWAYS_SAFE)` does not type-check
(`urllib/parse.py:878`). A fix makes `b'...'` the `bytes` class of the compat plugin, which changes every UDF with
bytes literals.

## Bytes literals, except tuples, static isinstance variables (E108, 2026-11-24, Codon fork f8d63f4)

All changes come from compiling `urllib.parse` unchanged, with the overlays.

- `b'...'` (also `B`, `rb`, `br`) in a `.py` file is the `bytes` class of the NES compat plugin, as in Python, when a
  class named `bytes` is visible. Before, it was a `str`, so `frozenset(b'AB')` held characters where Python holds
  ints. Adjacent bytes literals merge into one value. Raw bytes literals are not unescaped (`rb"\x41"` has 4 bytes).
  The token parser (`tok/grammar.gram`, regenerated `grammar.inc`) is the parser in use; the PEG grammar got the same
  change. Codon stdlib files (`.codon`) keep `str` (`min_bytes_literal`).
- The compat `bytes` class: constructor from a list or set of ints, `rstrip(chars)`.
- `except (A, B) as e: body` becomes one handler per class, in order (`min_except_tuple`). Before, every exception
  tuple failed with "expected type expression", also `except (ValueError, KeyError)`.
- `x = isinstance(...)` or `x = hasattr(...)` in a function of a `.py` file, when `x` has no other binding in the
  function, is a static bool, so `if x:` removes the branch that cannot run, as `if isinstance(...)` does
  (`min_static_isinstance_var`; `urllib.parse._coerce_args`).
- Known, not fixed: `hasattr` in a function whose paths return different types fails also without a variable
  (`if not hasattr(x, "upper"): return x + 1` then `return x.upper()`).
- Overlays (`urllib/parse.py`): `encode` and `decode` of the six result classes name the counterpart class, instead of
  class attributes that hold classes; `_check_bracketed_host` calls `IPv4Address` and `IPv6Address` itself, because
  `ipaddress.ip_address` returns one of two classes.

Results (`results/E108-*.jsonl`): real UDFs and differential cases unchanged from E107 (131 ok, 254 ok); repros: the
three new ones ok, others unchanged. The pinned archive has the same sources as the tested build.

Next urllib.parse blocker: `import unicodedata` in `_checknetloc` (`urllib/parse.py:432`). `unicodedata` is a C module;
5 real UDFs import it too.

## unicodedata, or in conditions, tuple returns with Optional, del of functions (E109, 2026-11-24, Codon fork 0ae793c)

- `unicodedata` (unicode plugin, `codon/unicodedata.codon`, natives in `src/Unicode.cpp`): `normalize` (NFC, NFD, NFKC,
  NFKD), `is_normalized`, `category`, `combining`, `decimal`, `unidata_version`, with the CPython error messages
  (`min_unicodedata`). utf8proc 2.11 has Unicode 17.0.0 and CPython 3.14 has 16.0.0. A character that Unicode 16 does
  not have has no decomposition and combining class 0 in CPython, and no composition includes it: it blocks reordering
  and composition. So `normalize` normalizes the runs between such characters separately and keeps the characters
  unchanged. This gives the CPython result: Unicode's stability rules keep the decompositions of older characters.
  A repro input with U+1ACF (combining class 230 in Unicode 17 only) checks it. `name`, `lookup`, `numeric` and `digit`
  are not implemented; no UDF uses them.
- Codon fork:
  - `or`/`and` in a condition: the condition expected a bool also of operands of other expressions, so
    `if (s or '') == 'x':` compared a bool (`urllib.parse._urlparse`, `min_or_value_in_condition`). Only `and`, `or`,
    `not` and the StmtExpr of a short-circuit pass the expected bool on.
  - A returned tuple with a T where the return type has an Optional[T] wraps that element, and a tuple return without
    Optional elements waits while the return type is unbound, as int returns do (`urllib.parse._splitparams`,
    `min_return_tuple_optional`). These two rules apply in Python modules (`inPythonFile`), also in libraries on
    NES_CODON_PYTHON_PATH, which do not count as user code.
  - A waiting return (int or tuple) still ends the code after it, as other returns do. Without this, the code after a
    static `if` with a return was type-checked (`_coerce_args` reached `str.decode`).
  - `del f` of a function or class is a no-op (`del _fix_result_transcoding`; before: an assertion in the IR
    translation; `min_del_function`).

Results (`results/E109-*.jsonl`): real UDFs 133 ok (E108: 131; `openalex_normalize_title` and `ykst_norm` now ok),
differential cases unchanged (254 ok); repros: the new ones ok, others unchanged. The other 3 `unicodedata` UDFs fail
for other reasons: an import inside the UDF function (strict rule), and two type errors in the UDF code.

urllib.parse: the type check of `urlparse` now passes. Next blockers: LLVM rejects
`_force_cast[Optional[NoneType], BaseException]` (4 UDFs, probably a `raise` of a value of type None); `unquote` needs a
real `bytearray` and a parameter annotated `bytes | bytearray | str` (2 UDFs); `kubeflow_extract_domains` passes a
JSON value.

## Module-initialization errors, raise from None, None assignments, IPv6 in ipaddress (E110, 2026-11-24, Codon fork 32f1820)

- NES: an exception that the module-level code of a Codon UDF raises and does not handle ended the process with
  abort(): the entry point runs the module initializer in a prologue outside the `try` of the generated wrapper, and
  `seq_throw` aborts when no handler exists. Found with an Undo recording of `urlparse` UDFs. Now `seq_throw` jumps back
  (longjmp) to `codonEnsureModuleInitialized` while an initializer runs, which keeps the error ("<class>: <message>
  (raised while the UDF module was initialized)") for the module, and the prologue returns status 1 with it in the
  error holder: each call of the UDF fails with that error, as each import of the module fails in Python. Codon frames
  have no destructors to skip, and the initializer's allocations are persistent. Test:
  `nes-systests/udf/CodonModuleInitError.test` (a module that raises at import, then a query in the same worker).
- Codon fork:
  - `raise X from None` failed in LLVM: the cause went through `Super._super(None, BaseException)`, a cast of an
    `Optional[NoneType]` to a pointer. Now it raises X with no cause, as a plain `raise` does; Codon keeps no implicit
    context that `from None` would suppress (`min_raise_from_none`; `ipaddress` uses it 4 times).
  - A variable that a Python function also sets to None (`x = None`) is an `Optional[T]` from its first binding, also
    when it is first bound in several branches (a declaration with an open `Optional`). Before, x was a T, and `x = None`
    failed at run time with "optional unpack failed" (`urllib.parse._hostinfo`: `if not port: port = None`;
    `min_optional_none_assignment`).
- Overlay `ipaddress`: IPv6 values have 128 bits, a Codon int has 64. `_ALL_ONES = 2**128 - 1` wrapped to -1, so every
  IPv6 address was too large, and the IPv6 networks of `_IPv6Constants` raised at import, which ended every UDF that
  imports `urllib.parse`. Now `IPv6Address` works for values below 2**63 (the parser builds the value as a `UInt[128]`
  and raises OverflowError for larger ones), `IPv6Network` raises OverflowError (its netmasks need 128 bits), and
  `_IPv6Constants` holds no networks. The `is_*` properties of `IPv6Address` give the exact results for the values
  below 2**63, which are all in `::/65`. `_nes_check_ipv6` validates IPv6 text without the value; the `urllib.parse`
  overlay uses it in `_check_bracketed_host`, so `urlparse` gives the CPython results for IPv6 hosts too.
- Known, not fixed: `ParseResult.port` rebinds a `str` variable to an `int` (`port = int(port, 10)`), the "variable
  changes its type" pattern, as in 15 rejected real UDFs. No urllib UDF here uses `.port`.

urllib trial: `w3c_referrer_domain`, `w3c_traffic_type` and `viraltexts_make_url` now compile and match CPython
(about 12 s to compile each). `redshift_periscope_url_domain` imports inside the UDF function (rejected on purpose).
A `urlparse` check with ports, bracketed IPv6 (also with a scope id), a bracketed IPv4 address, invalid IPv6 and a
`mailto:` URL gives the CPython results for scheme, netloc, path, query and hostname.

Results (`results/E110-*.jsonl`, `E110-urllib-codon.jsonl` for the trial): real UDFs and differential cases unchanged
from E109 (133 ok, 254 ok); repros: the two new ones ok, others unchanged. Not run yet: `CodonModuleInitError.test`.
The systest binary does not build: its venv step fails because the pyarrow install in the build venv
(`udf-process-venv`) is incomplete (no `METADATA` since 2026-11-13). The runner shows the new behavior: each row fails
with "ValueError: ... (raised while the UDF module was initialized)", and the process does not end.

## Module-initialization errors in the worker, regression script (E111, 2026-11-24)

- Correction to E110: the longjmp from `seq_throw` worked only without a C++ handler above the UDF (the runner). In the
  worker, `handleTask` has a `catch (...)`: the Codon exception unwound into it as a foreign exception, and
  `tryLogCurrentException` ended the process with "terminate called without an active exception" when it rethrew it.
  Now `codonEnsureModuleInitialized` catches the exception itself with `catch (...)`, the nearest handler, and `seq_throw`
  only records the exception object while an initializer runs. `std::current_exception()` is empty for a foreign
  exception, which tells a Codon exception (message from the recorded object) from a C++ one (rethrown to read
  `what()`). No longjmp is left.
- `nes-systests/udf/CodonModuleInitError.test` passes (2 queries: the error, then a query in the same worker), and so
  do `function/PythonUDFError.test` (2), `udf/CodonJsonResult.test` (14) and `udf/CodonFunctionLocalImport.test` (4).
  The test module first only raised in a function, so the function's result type was None and `x + LIMITS` did not
  type-check; it now fails in `int()` at import.
- The systest venv was incomplete because the build directory is a symlink into /tmp
  (`/tmp/claude-2545/nes-build-pinning`), a tmpfs that systemd-tmpfiles cleans of files older than 10 days. The cleanup
  on 2026-11-23 removed the files of the venv from 2026-11-13 that nothing had read (pyarrow's METADATA, the build
  stamp). Deleting the venv directory made the build create it again.
- The regression is now in the repository: `regression.sh BUILD_DIR EXPERIMENT` runs the real UDFs
  (`cases/real-udfs.cases`), the differential cases (`cases/diff-compat.cases`; its 222 builtin cases come from
  `gen_builtins.py` at each run), the repros and the urllib.parse trial (`cases/urllib.cases`, with `pylib/warnings.py`
  first on NES_CODON_PYTHON_PATH). Before, the case lists and the trial setup were only in the session's /tmp
  scratchpad.

Results (`results/E111-*.jsonl`, made with `regression.sh`): each case has the same status as in E110 (real UDFs 133 ok,
differential 254 ok, repros 80 ok, urllib 3 ok).

## Dict literals with values of different types as records (E112, 2026-11-24, Codon fork e5686bd)

Of the 17 real UDFs rejected for type errors in E111, 7 (all tuplex) build a dict literal with values of different types
(`{"price": "$1,200", "offer": "sold", "sqft": 1200}`) and read it with literal keys. Codon's Dict has one value type,
so the literal did not compile.

- Codon fork: a dict literal in a `.py` file whose keys are distinct string literals and whose values have types that
  do not unify becomes a record. That is a generated class, one per key list and generic over the value types, whose
  `row["sqft"]` (a literal key) has the type of that value: `__getitem__(key: Literal[str])` is a chain of static
  `if`s, and only the matching branch is compiled. It also has `__setitem__` (literal key), `in`, `get`, `len`, `keys()`,
  iteration over the keys, `values()` and `items()` as tuples (a `for` loop over them is unrolled per value type),
  `repr`/`str` in the dict format, and `KeyError(repr(key))` for a missing key, as in Python. A record converts to
  another instance of its class through `__as__` (the fork's return conversion now also applies between instances of
  one generic class), so a function may return `{..: Optional[str]}` and `{..: str}` records with the same keys
  (`min_dict_mixed_returns`).
- Rules found by the regression: literal values have static types (`Literal[int]` 1 and 2 do not unify), so the check
  compares non-static types; otherwise 8 working UDFs with dicts of int literals became records. `Optional[T]` is
  compatible with what T fits, not with everything. While a value has no type yet, the literal waits, as Codon's Dict
  path does; deciding early made `{"method": match[1], ..., "status": int(match[3])}` a Dict.
- json plugin: `json.dumps(..., sort_keys=True)`, and records (through `items()`).
- Not supported: a generator expression over `items()` or `values()` (Codon: "generator cannot be compiled" for a
  tuple of different types; a `for` loop works), run-time keys, new keys. A literal whose values unify stays a Dict, so
  no UDF that compiled before changes.
- Known, separate: Codon's Dict raises `KeyError(str(key))`, so `str(error)` lacks the quotes that CPython shows.

Results (`results/E112-*.jsonl`): real UDFs 140 ok (E111: 133; the 7 tuplex UDFs), differential cases unchanged
(254 ok), repros: the two new ones ok, others unchanged, urllib unchanged (3 ok).

## Optional in containers (E113, 2026-11-24, Codon fork 56ab86e)

Two real UDFs failed with `Optional` values inside containers.

- `result["number"] = m.group(1)` (`barts_extract_building_components`): the cause was not the dict. With an
  `Optional[Match]` receiver, the type of `m.group(1)` is not known in the first round; `o = m.group(1); f(o)` with
  `f(x: str)` bound the untyped `o` to str, and the later `Optional[str]` did not fit. A declared `o: Optional[str]` or
  `m.__val__().group(1)` worked. Codon fork: in a function of a Python file, a call whose argument has no type yet and
  whose parameter has a concrete non-Optional type waits for a later round; when nothing else changes, the binding
  happens as before (the deferred-binding mechanism of the int returns), so no inference that worked before stalls.
  Declaring the result types of `Match.group` (re plugin, one overload per number of groups) alone did not help; the
  declarations stay, as they type the calls earlier. The UDF itself is now rejected by the import rule
  (`import re` inside the function), on purpose.
- `[("elsevier...", None), ("pubs.acs.org...", "other-oa"), ...]` (`openalex_normalize_license`): Codon fork:
  `wrapExpr` wraps a tuple's element T where the expected tuple has `Optional[T]` (list appends, calls, returns; the
  E109 rule covered returns only), and list literals merge tuple element types, so the list is
  `List[Tuple[str, Optional[str]]]` in any item order.

Results (`results/E113-*.jsonl`): real UDFs 141 ok (E112: 140; `openalex_normalize_license`), differential cases, urllib
and the other repros unchanged; `min_optional_in_containers` ok.

## The benchmark suite in the regression (E114, 2026-11-24)

`regression.sh` has a fifth set, `benchmark-codon`: the UDFs of the benchmark suite, compared with CPython as the other
sets are (correctness, not speed).

- `cases/benchmark.json` (made by `sample_benchmark_inputs.py` from the downloaded UDFBench data, e.g.
  /dev/shm/streamudfbench-data): the 24 INLINE UDFs of `benchmark/UdfBenchCodonNumba.test`, with their declared types and
  40 input rows each, taken from the columns and constants that the test's queries give them. The rows are taken at
  even steps through the file, mostly with non-empty arguments, plus two rows with an empty one. Also the 4 INLINE micro
  UDFs of `benchmark/PythonUdf*.test` (`inc`, `upper`, `lcg`, `chunks`), with codon_diff's random rows. Not included:
  the adapted `addnoise` (random noise, so it never equals CPython's result) and `cb_numpy.score` (CPython has no numpy
  here; installing it needs a decision).
- `gen_benchmark_cases.py` writes the 28 cases at each run: the UDF's module (or body) with the header. The UDFBench
  module imports its functions from the package `StreamUDFBench.scalar`: codon_diff.py has a new header line
  `codon-fuzz-import-path` (relative to the repository; the runner gets another `--import-path`, the reference the
  directory on `sys.path`). The header pattern now accepts hyphens in the key.
- In CPython, the sampled rows give values (not errors) for all UDFs; the `None` results are the rows with empty
  arguments, and `jaccard` without shared authors.

Results (`results/E114-*.jsonl`): benchmark 28 of 28 ok; the other four sets unchanged from E113 (real UDFs 141 ok).

## Two fork regressions found by Codon's test suite (E115, 2026-11-24, Codon fork 066d5a7)

A separate session ran Codon's own test suite (codon_test, 640 cases) on the fork and on its upstream base, see
/data-ssd/lukas/codon-tests/FINDINGS.md. Two failures were regressions of the fork:

- `import numpy` failed in every program: "name 'D' is not defined" (`stdlib/numpy/npdatetime.codon`). The forward
  references rule (`nesForwardReferences`) turned every simple string in an annotation into a name, also in Codon's own
  files, where strings are static arguments (`datetime64['D', 1]`). It now applies to `.py` files only (the test
  session's patch). This was the cause of the "numpy datetime bug" group of the real UDFs: `redshift_aws_f_cosine_similarity`
  now fails later (a JSON `Value` passed to a numpy function), `redshift_periscope_binomial_hpdr` at `scipy.stats`.
- `class B[U](A[U])` failed with "name 'U' is not defined". Three fork rules typed the base `A[U]` before or apart from
  the class's own type parameters: the namedtuple tuple-base check (commit 8f558f04, the first bad commit of the test
  session's bisect), the rule that a subclass without fields and without `__init__` uses its base's `__init__`
  (`'type[A[U]]' does not match expected type 'type[A[U]]'`, hidden behind the first), and the inherited-reader copies.
  They now skip a class whose bases use its own type parameters (compared by unmangled names). A first version skipped
  every class with type parameters; that also hit classes with inferred fields (ClassDeduce gives them generics) and
  broke `min_abstract_via_builtin`, `min_super_abstract` and the three urllib UDFs in the regression.
- `min_generic_base_class` (a generic base with a declared field and methods, and one without fields). Not covered:
  a generic class whose fields are only assigned in `__init__` (field deduction does not handle explicit type
  parameters), and `T.__name__` (a CPython `TypeVar` named `T`, a concrete type in Codon).

Results (`results/E115-*.jsonl`): all five sets unchanged from E114 (real UDFs 141 ok, benchmark 28 ok); the new repro ok.

## Union return types (E116, 2026-11-24, Codon fork b0bc3bd)

Two real UDFs return a number on some paths and their `str` argument on others (`return 1` ... `return col`;
`return {...}[col]` and `return col` in `except KeyError`), and their callers only call `str()` on the result.

- Codon fork: in a Python function with at least two `return value` statements, each return records its value's type
  and waits while the return type is open (the deferral mechanism of the int returns). Once every return has a type
  (a class with open generics, e.g. `Tuple[str, Optional[T]]`, counts as known), types that fit each other go on as
  before: equal types, one class (records convert through `__as__`), int and float, Optional or None. Types of different
  classes make the return type `Union[...]` of them, and each return wraps its value (`wrapExpr`, `Union._new`); `str()`,
  `isinstance` and methods that all members have work on the result. If the iterations stall first (a recursive call
  needs the function's own type, or a return in a branch that a static `if` removes), everything goes on as before.
- Codon's `wrapExpr` realizes an open union right after adding the first type, so the union is built explicitly from
  all types; unions with an Optional member are left out, as the fork's `or` handling notes they do not work.
- Found by the regression: counting only realizable types made the `(str, None)` return of `min_return_tuple_optional`
  wait until the iterations stalled, and the `(str, str)` return then bound first.
- Not changed: int and float returns still give float (`return x / 2` and `return x` gives `0.0` where CPython gives
  `0`), and operations that not all members support (`r + 1` on `Union[int, str]`) are compile errors, where CPython
  fails only on the rows with the other type.

Results (`results/E116-*.jsonl`): real UDFs 143 ok (E115: 141; `pamepi_rename_vaccine`, `pamepi_strings_to_numbers`),
the other sets unchanged; `min_union_return` ok.

## `-> int` annotations on float returns (E117, 2026-11-24, Codon fork dc21191)

`rewiring_extract_mean_wwr` is annotated `-> int` but returns `sum(values) / len(values)`, a float. CPython does not
enforce return annotations. Codon rejected the function: "'int' does not match expected type 'float'".

- Codon fork: in a file whose path ends in `.py`, a plain `-> int` return annotation is dropped and the return type is
  inferred from the returns. Functions that return only ints still return int. Recursive functions with `-> int` still
  compile (inference falls back when a call needs the function's own type).
- `inUserCode()` is not usable here: it is false for imported UDF modules and true for the plugin's `.codon` files,
  whose `-> int` externs then failed to realize. Other annotations (`-> float`, `-> str`, `-> bool`) are unchanged.
- `min_int_annotation_float`: a float return, an int return and a recursive function, all annotated `-> int`.

Results (`results/E117-*.jsonl`): real UDFs 144 ok (E116: 143; `rewiring_extract_mean_wwr`), the other sets unchanged;
`min_int_annotation_float` ok.

## Mutable JSON values (E118, 2026-11-24)

Nine real UDFs failed on NES's `json.Value` (the one type that `json.loads` returns). The cause was not a missing type
narrowing after `isinstance`: `isinstance` already checks the kind of a `Value` at run time, and the code then calls
methods that `Value` did not have.

- `json.codon`: `Value` gets item assignment and `del` (int, str and Value keys), slicing of arrays and strings, the
  mutating list methods (pop, append, extend, insert, remove, reverse, sort, clear, index, count, copy) and dict methods
  (pop with and without default, setdefault, update), `casefold`, and `+`/`-` on numbers (`+` also on strings and
  arrays, so `d["n"] += 1` works). Stored Codon values are converted to Values (`_to_value`, static dispatch as in
  `dumps`). `dumps` takes `ensure_ascii` and `separators`.
- `min_json_value_mutation`: slicing, pop, extend, append, insert, `+=`, assignment of a list and a dict, `pop(k, None)`,
  casefold and the three `dumps` options.
- Still rejected: `redshift_periscope_json_array_{pop,concat,reverse}` now type check, but import json inside the
  function (the strict rule against lazy imports, E61). `_push` and `_sort` rebind a variable between `[]` or a
  `List[Value]` and a `Value` (the rebinding category). `moesif_firehose_rule_match` next fails on `MISSING = object()`.
  `redshift_aws_f_cosine_similarity` needs numpy on Values.

Results (`results/E118-*.jsonl`): real UDFs 146 ok (E117: 144; `scielo_drop_abstract_index`, `pyflink_update_tel`),
the other sets unchanged; `min_json_value_mutation` ok.

## Missing standard-library modules and functions (E119, 2026-11-24, Codon fork ea79dc2)

The rejects of the real UDFs that name a module were counted (E118). Third-party packages (shapely, h3, pandas,
apache_beam, ...) are reference errors: CPython has them not installed either. The standard-library gaps were
`urllib.parse` (9, needs the CPython library on the path), `base64` (5), `hashlib` (3), `logging` (3), `struct` (2),
`typing.AnyStr` (2) and single functions.

- NES compat plugin (modules beside `nes_compat`, as they use its `bytes`):
  - `base64.codon`: b64encode/b64decode (altchars, validate; without validate, characters outside the alphabet are
    skipped, as in binascii), urlsafe, standard_, encodebytes/decodebytes, b32 and b16.
  - `hashlib.codon`: md5, sha1, sha224, sha256, sha384, sha512, sha3_224/256/384/512 and new(name), with update, digest,
    hexdigest, copy, name, digest_size and block_size. The data is kept until digest(). Codon has no int literals at or
    above 2**63, so the 64-bit constants are written signed and converted with u64(). All digests equal CPython's in the
    repro, including multi-block inputs.
  - `logging.codon`: loggers, levels and the logging calls; records are dropped, as a compiled UDF has no output stream
    (the UDF ABI rejects fwrite; CPython writes them only to stderr).
  - `bytes.fromhex`, `bytes.hex`, `bytes * int`; `json.loads` takes bytes.
- Codon fork:
  - `str.format`: auto, numbered and keyword fields, `!r`/`!s`/`!a`, format specs; a field selects its argument in a
    loop that Codon unrolls per argument type. No nested fields, attribute or index access.
  - `int`/`float.__format__`: the `%` type and `_` grouping (fmt has neither). With `%`, the width counts one
    character less than in CPython.
  - `T | None` in annotations is `Optional[T]` (Codon only had `A | B` of two types).
  - In `.py` files, parameters and returns annotated `Any` or `AnyStr` (also `| None`, `Optional[...]`) count as not
    annotated: Codon's `Any` is a box without the value's methods. `typing.AnyStr` exists.
  - `ValueError(value)` and `ValueError(a, b, ...)` (str of the exception: str(value) or the repr of the arguments).
  - `string.capwords`, `math.isqrt`, `sys.version_info`.
- `min_base64_hashlib_logging`, `min_stdlib_gaps`.
- Next failures of UDFs that now import: `ukho_transform_event_to_splunk` (Optional[Optional[str]]),
  `aws_kinesis_validate_fields` (`isinstance(x, t)` with t from a dict), `splunk_firehose_process_records` (a variable
  rebound from a json Value to a str), `plpython_awesome_sha3_512` (import inside the function). `num_c26_math_mix` now
  compiles and differs where `abs(-2**63)` overflows the 64-bit int.

Results (`results/E119-*.jsonl`): real UDFs 158 ok (E118: 146; bigquery_docs_parse_email, redshift_periscope_format_num,
sqlite_beets_bytelower, sqlite_beets_regexp, cape_tokenizer_to_token, upi_hash_id, tuplex_flights_capwords,
tuplex_flights_format_time, aws_msf_celsius_to_fahrenheit, credit_decode_decimal_base64, jkaiml_calculate_vwap,
td_kinesis_transform); differential cases 256 ok (E118: 254; b111 `_` grouping, b120 str.format); the other sets
unchanged.

## Function-local imports hoisted instead of rejected (E120, 2026-11-24, Codon fork 8238808)

The strict rule of 41f864da90 (reject an INLINE UDF if a function it uses has an import in its body) blocked 15 real
UDFs. The reason for the rule stays: Codon initializes a module imported inside a function at the first call, in the
per-invocation arena that NES reuses (UDFBench addnoise crashed this way), and a match on "also imported at file level"
can be fooled by a conditional file-level import.

- Codon fork (`nesHoistFunctionImports`): in a `.py` module and in a JIT cell (the code of a UDF), every function-local
  import whose module resolves is also imported at the start of the module, unconditionally, as
  `import M as __nes_hoisted_import_k` (for `from M import n` with a submodule n, also `M.n`). Codon then loads the
  module at the top level in the module initializer; the original statement binds its names as before and emits no
  call, or a call that returns at the `loaded` flag. Hoisted statements are recorded as "file:line" in
  `Cache::nesHoistedImports`. `from C` and `from python` imports and modules that do not resolve are not hoisted.
- NES (`rejectFunctionLocalImports`): accepts recorded statements and still rejects the others. For imported UDF
  modules the check adds one line, because Codon reads them with `from nes_compat import *` prepended.
- Difference to CPython: the imported module's top-level code runs when the UDF module loads, not at the first call.
- Tests: `CodonFunctionLocalImport.test` (the former rejections are accepted with their results; a function-local import
  of a missing module is rejected), `StreamUDFBenchScalarUdfs.test` expects the checksum of `addnoise_inline` (same as
  OUT_OF_PROCESS). A temporary test ran `addnoise_inline` 36 times on the UDFBench tiny data (6 concurrent queries,
  3 rounds) without a crash; no control run without hoisting was made. Repro `min_import_inside_body`.

Results (`results/E120-*.jsonl`): real UDFs 170 ok (E119: 158; 12 of the 15 blocked UDFs; `remove_accents` now differs
because bytes.decode only supports strict UTF-8, `credit_calculate_days_birth` imports dateutil, which does not resolve,
`redshift_aws_f_format_number` needs print); urllib 4 ok (E119: 3); the other sets unchanged.

## Compile time across the regression runs (2026-11-28, from the recorded results, no new run)

Runner `compile_ms` (Codon front end and LLVM, JIT not included) of the cases that compiled in every run, median per UDF.
Chart: /data-ssd/lukas/kaggle-nfl/m3/plots/compile_time_history.png (script: compile_history_plot.py in the session
scratchpad, recreatable from the result files).

| Suite | E113-E118 | E119 (fork ea79dc2) | E120 (fork 8238808) | E123-E143 |
|---|---|---|---|---|
| Compat diff cases, 120 UDFs | 2.10-2.16 s | 2.54 s (+18 %) | 2.48 s | 2.45-2.58 s |
| UDFBench + micro, 28 UDFs | 3.58-3.67 s | 3.70 s | 4.14 s (+12 %) | 4.08-4.26 s |
| ML suite, 42 UDFs (E137-E147) | - | - | - | 12.1-12.9 s, no trend |

- Two steps, both on 2026-11-24; no further change up to E143 (and E147 for the ML suite).
- E119 (`str.format`, `%` and `_` number formats, other stdlib gaps): the diff cases +0.38 s per UDF. The likely cause
  is the larger `int.__format__`/`float.__format__` (`_nes_spec_extras`), which every f-string with a number realizes.
  Not measured per commit.
- E120 (function-local import hoisting): UDFBench +0.3 to +1.0 s per UDF, the 4 micro UDFs unchanged. The UDFBench
  UDFs have no imports, and no `.py` module in the fork stdlib or in nes-python-udf has a function-local import, so
  the cause is not known. The diff cases do not show this step.
- Not covered: the fork commits after E143 (bytes builtins, numpy changes, the compile-time branch).

**Per commit (Codon CLI, 2026-11-28; /data-ssd/lukas/codon-tests/FINDINGS.md).** The E119 step is the fork commit
ea79dc2: `str(n)` compiles in 3.03 s instead of 2.40 s, a program without numbers is unchanged. Cause: int/float
`__repr__` went through `__format__`, which now always compiles the '%'/'_' extras. Fork 73b25bf calls the plain
formatter from `__repr__`: 2.43 s. Fork 8238808 (E120) adds no compile time in the CLI (3.04 s); the E120 step of the
UDFBench cases in NES is still not explained. The NES port does not use these fork commits yet.

## E150: Codon fork 9309bed in NES (2026-11-28, NES 7ee723f410, relwithdebinfo)

Port codon-compiler#48 at fork 9309bed (compile-time branch plus the number repr fix, np.array of tuple lists, tuple()
of records, static if in type arguments; local tarball). Same commands as E143: regression.sh, ml/run.sh, UDF systests
in INTERPRETER and COMPILER mode (logs in /data-ssd/lukas/kaggle-nfl/m3/E150).

- Status: no change against E143 in any set (real UDFs 170 ok, diff 264 ok, repros 99 ok plus the new
  `min_tobytes_bytes` as reference-error, urllib 4, benchmark 28) and none against E147 in the ML suite (66 ok).
  Systests: 410 queries passed in each mode (E143: 387, fewer tests then), 6 failed (the same 6 as E143: NumbaInline,
  PythonUdfVenv, Iris*).
- Compile time (runner compile_ms, median of the cases ok in both runs): diff cases 2.50 -> 2.14 s (the level before
  E119), UDFBench 4.09 -> 3.90 s (the E120 step is still partly there), ML suite 12.2 -> 10.7 s (E147 -> E150).
  Chart: /data-ssd/lukas/kaggle-nfl/m3/plots/compile_time_history.png.

## E151, E152, E153: all relevant experiments again, to find regressions (2026-12-02/03)

Question: did the Codon and Python UDF changes since the old experiments make something wrong or slower?

- E151: NES cb5224b536 to 77780c7c93, before the fixes. E152 and E153: NES a14e2ccbfc, with the fixes. E153 repeats the parts of E152 that
  ran while another build used the CPUs. relwithdebinfo, compiled mode, compile cache off, boost off (2.12 GHz).
- Scripts: `fuzz/regression.sh`, `ml/run.sh`, `ml/e2e_bench.py`, and the new `harness/perf_regression.sh BUILD EXPERIMENT PART...`. It waits
  until other processes use fewer than 2 CPUs. `harness/compare_experiments.py OLD NEW` compares two result files.
- Chart: `results/E153-regression.png` (`harness/regression_plot.py`): time now / time in the earlier experiment, per UDF or query.

**Correctness.** No state and no checksum changed against E150 in the real UDFs, differential cases, repros, urllib, UDFBench and the
ML suite; the repros have one new ok case, `min_int_float_signs`.

**Regressions found**

| What | Now against before | Cause | State |
|---|---|---|---|
| Short UDFs without the engine (`extractid`, `extractyear`, `log_10`) | E151: up to 3.3x slower than E87 | code point counts, `int(str)` with Python's grammar, and the module state lookup in each call | fixed in a14e2ccbfc, except `extractyear/month/day` 1.4-1.7x (about 50 ns per call, the Python grammar of `int()`) |
| `addnoise` (`random.gauss`) | 74 -> 219 ns alone, 2634 -> 2889 ns in a query | `Random.gauss_next` is in the module state, which NES restores before each call: the second number is thrown away, and a 4 KB page is copied back | fixed in the Codon fork 573b23c, see E154 |
| `np.array([price, 1.0])` with a nullable `price` | compiled at E57, now "cannot coerce types 'float' and 'Optional[float]'" | `CREATE FUNCTION` compiles once with the declared types, so an argument without NOT NULL is an `Optional`, also for a NOT NULL column; the fork then makes an array of `Optional` | known limit, not a bug to fix (see below); repro `min_np_array_optional`; `PythonUdfLogisticScoreLarge.test` declares NOT NULL |
| `StreamUDFBenchScalar.test` query 8 | failed on a NULL list | the inline entry points no longer check for None, and the test was not adapted (it needs the large data, so no run showed it) | fixed (6baa82fec2) |
| `PythonUDF.test` | expected `3.14443` | the fork now prints floats as CPython | fixed (6baa82fec2) |
| `int("+-5")` | gave -5, CPython raises | sign parsed twice | fixed in a14e2ccbfc |

**Known limit: `np.array` with a nullable value** (decided 2026-12-03). `np.array([p, 1.0])` does not compile when `p` is nullable. NumPy
makes an object array of a None, and the arithmetic on it raises a TypeError, so such a UDF works only without NULL values. Declare the
argument NOT NULL, or use one of these, which compile and give CPython's result for values that are not NULL: `if p is None: return None`
before it, `np.array([float(p), 1.0])`, `np.array([p, 1.0], dtype=np.float64)`. The one correct program that does not compile is
`if p is None: p = 0.0` before `np.array([p, 1.0])`: `p` stays an `Optional` after the assignment; `float(p)` avoids it.

**Speed, new time / old time (geometric mean)**

| Group | Ratio | Against |
|---|---|---|
| UDFBench with Codon, UDF alone | 1.12 (median 1.02) | E87 |
| UDFBench with Codon, in queries, 1 worker | 0.99 | E76, E77 |
| UDFBench with Numba, alone and in queries | 0.99, 0.99 | E78, E76 |
| UDF processes with shared memory | 1.02 | E57, E52 |
| ML pre and post UDFs with Codon | 0.82 | E138 |
| ML pipelines end to end (pre, model, post; 23 models) | 0.91 (median 0.96) | E134, E136, E140, E146, E148, E149 |
| Compile time of UDFBench, ML UDFs | 0.83, 0.80 | E76/E77, E138 |

The NFL query (kaggle): 120 videos in 630 s, score 0.9441 (before: 627 s, 0.9441); small input 0.9764 (0.9765).

**Not caused by NES: queries without a UDF and cheap INLINE queries are slower than the records of E54 to E61** (native scan 290 -> 133 M
rows/s, `inc_inline` with 16 workers 42 -> 65 ns per row). `/sys/kernel/mm/transparent_hugepage/shmem_enabled` is `never` since the last
reboot and was `advise` then, so the buffer pool has 4 KB pages and the first touch of an 8 GB pool costs about 1.5 s per query. An A/B of
the E57 commit (3f19db4f1a) and this one under today's setting gives 0.98 to 1.10 for native scans and 0.79 to 1.07 for the
CSV queries without a UDF. The first four queries of `PythonUdfInline.test` (8 GB pool, pinned): 0.85 to 0.88 with 16 workers and 0.94 to
0.99 with 1 worker (`results/E152-ab-e57.txt`). Set it to `advise` before a comparison with these records.

**Systests.** All UDF and inference tests with their large inputs (the UDFBench tiny files and Nexmark `bid_653M.csv`). The large-input
tests run in compiled mode only, the others in both modes. Still failing, and not caused by these changes: the two Iris tests (numpy and
iree are not in the venv), and the CPython query of `PythonUdfLogisticScoreLarge.test`, which needs longer than the 300 s limit of systest
(18 M rows at 13 us; the E57 build is as fast). `worker-offline-test` fails in the relwithdebinfo preset, because it looks for INFO lines
and the preset compiles with WARN.

**Found on the way.** A CSV row of about 14 MB (the segformer output in base64) spans more buffers than the `SequenceShredder` has slots
(sequence number 1024 "out of range"). The task then repeats forever, the query does not end, and later queries do not start. E140 left this
query out (`--shapes pre,e2e`).

**Not repeated:** the NUMA, pinning and process-count studies (E01 to E51), the PyPy-only, LPython, Babelfish, HiPy and free-threading
experiments: they measured other systems or settings that later work did not change.

## E154: the number that `random.gauss` keeps is not reset before a UDF call (2026-12-03)

`random.gauss` makes two numbers at a time and keeps the second one for its next call (`gauss_next`). It was a field of the `Random` object,
in the module state that NES restores before each call. The fork (573b23c, `stdlib/random.codon`) now keeps it in the generator's memory
(`nes_udf_random_state`), which NES does not restore.

- NES 39508419cc (before) and 52d4f93a03 (after), relwithdebinfo, compiled mode, boost off, compile cache off.
- Commands: `udfbench_runner.py --compilers Codon --udfs addnoise,extractid,log_10` with and without `--python-compat`,
  `udfbench_codon_bench.py --rounds 3 --udfs addnoise,extractid`, `fuzz/regression.sh BUILD E154`. Raw: `results/E154-*`.

**It was also a wrong result, not only slow.** E151 to E153 did not find this, because no case compared random numbers with CPython. With
`random.seed` at module level, the sequence was not CPython's (only the first number of each pair). When the module called `random.gauss`
once while it loaded, every UDF call returned the same number. New repros: `min_random_gauss_sequence` and `min_random_gauss_at_import`
(diff before, ok after), `min_random_gauss_seed_in_call` and `min_random_gauss_instance` (ok before and after).

| `addnoise`, ns per row | Before | After |
|---|---|---|
| alone, PYTHON_COMPAT | 209.5 | 87.7 |
| alone, C numerics | 181.8 | 83.7 |
| in a query, 1 worker | 2840 | 2691 |

The controls `extractid` and `log_10` changed by at most 4%. E87 had 74 ns alone, E76 2634 ns in a query: the rest is the cost of entering a
call, which all UDFs have.

Regression: no status and no checksum changed against E152 in the real UDFs, differential cases, repros, urllib and benchmark sets.
Systests `CodonFunctionLocalImport` (10) and `StreamUDFBenchScalarUdfs` (76) pass. In the fork, the 12 tests of `random` and `numpy.random`
pass. The ML suite was not repeated: the change is only in `random.codon`.
