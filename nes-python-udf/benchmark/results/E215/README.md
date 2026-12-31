# E215: urllib.parse UDFs: getattr with a run-time name, bytes.decode error handlers, string escapes (2026-12-31)

## Question

The urllib suite runs the 9 real UDFs that import urllib.parse, with CPython's library and the overlays. In E214, 4
gave the CPython result, 2 gave different results and 3 were rejected. What do the other 5 need?

## Causes

- redshift_aws_f_parse_url_query_string, redshift_periscope_url_param (diff): `unquote` calls
  `bytes.decode(encoding, errors='replace')`. The fork accepted only strict UTF-8 and raised ValueError.
- redshift_aws_f_parse_url (reject): `getattr(parsed, part)` with the attribute name from the input. Codon's getattr
  needs a static name.
- dbmdz_parse_facebook_links (reject): `dest: str` gets a list in an inner if (`dest = parsed_query["u"]`), and the
  function is declared `-> str`. E214 made no merge variable for a binding in a nested statement.
- kubeflow_extract_domains (reject): the elements of `json.loads` are JSON `Value`s that go into `urlparse`. The UDF
  also uses `re` without an import, so in CPython every element is None.

## Change

Fork commit 2540e5c7 (parent 0737805c), port codon-compiler port-version 61. NES: union results in
`_nes_result_bytes` (PythonUdfCompiler.cpp).

- bytes.decode (bytes.codon, error.codon): UTF-8, ASCII and Latin-1 with their CPython aliases. The error handlers
  strict, replace, ignore and backslashreplace replace each maximal invalid subpart, as CPython does. strict raises
  UnicodeDecodeError with CPython's message. surrogateescape and surrogatepass raise ValueError, because a Codon str
  holds UTF-8 and cannot hold lone surrogates. New classes UnicodeError and UnicodeDecodeError.
- getattr with a run-time name (special.cpp, call.cpp): the name is compared at run time with the public fields and
  properties of the object's class (no leading underscore, no methods). The match gives the value, else
  AttributeError with CPython's message. The result type is the type of the candidates: Optional[T] with a None or
  an Optional, a Union for several types. `getattr(obj, name, default)` works with a static and a run-time name.
- String escapes (common.cpp, grammar): in a str literal, `\uXXXX`, `\UXXXXXXXX`, `\xhh` and octal escapes give the
  UTF-8 form of the code point. Before, `\u` and `\U` stayed as backslash text, and `\xe9` gave the single byte 0xE9
  (invalid UTF-8). In a bytes literal, `\x` and octal give one byte, and `\u`, `\U` stay as written. `\N{name}` needs
  Unicode's name table and is now a compile error (before: backslash text). numpy's npio builds its magic bytes at
  run time.
- Merge variables for nested bindings (scoping.cpp): an if statement that binds x only in a nested statement gets
  `x' = x` before it. Every mention of x in the if statement and after it uses x'.
- Parameter and return hints (function.cpp, infer.cpp, assign.cpp): a parameter of a Python function has a union
  hint key, so a parameter that gets a value of another type becomes a Union on the retry. A return value that does
  not fit the return annotation, or a union value for a non-union return type, adds a hint, and the retry ignores the
  annotation.
- Unions with None (assign.cpp, typecheck.cpp, union.codon, op.cpp): a hint splits Optional[T] into T and NoneType.
  An Optional value goes into such a union as it is: `Union._new` gives its content or None (before, the value was
  unwrapped first, which failed for None). `u is None` tests the active member. This fixes urllib's
  `ParseResult.port` (`port = int(port)` inside `if port is not None:`), which the run-time getattr compiles.
- hasattr on a union (special.cpp): a method of the Union class itself is true. A member without the attribute adds
  no run-time test, so with no such member hasattr is a static False.
- NES `_nes_result_bytes`: a Union result gives its active member. A member that is not text raises TypeError at run
  time. The `__nes_str__` test stays first, because json.Value is also a Union.

## Setup

vcpkg reinstalled port 60, then the fast loop (`fastloop.sh FORK NES`) on buildtree src/ac1620cda3-507accfc98.clean:
the changed fork files are copied in, libcodonc.a is rebuilt and swapped into cmake-build-relwithdebinfo-libstdcxx-none,
and the runner is relinked.

- `RUNNER_ARGS="--library-path nes-python-udf/benchmark/fuzz/pylib --library-path /usr/lib/python3.14 --overlay-path
  nes-python-udf/codon-overlays/cpython-3.14" ./run_cases.sh RUNNER cases rows.tsv WORK e215`
  (`cases-results.txt`). run_cases.sh is E212's script with the variable RUNNER_ARGS.
- Regression: `taskset -c 8-15 fuzz/regression.sh cmake-build-relwithdebinfo-libstdcxx-none psi-getattr results/E215`
  (`psi-getattr-*.jsonl`), compared with E214 `psi-records-*`.

## Result

- `cases/` (6 cases): all give the CPython result. g1: bytes.decode error handlers and codecs. g2: getattr with a
  run-time name and with defaults on a class with a property. g3: getattr on a urlparse result for all 10
  attributes. g4: an annotated parameter rebound to a list in a nested if, through `-> str`. g5: string escapes.
  g6: an Optional[str] that becomes an int (the `ParseResult.port` pattern).
- urllib suite: 8 of 9 give the CPython result (E214: 4). Still rejected: kubeflow_extract_domains.
- Regression against E214: the 4 urllib UDFs above changed to ok. c30_str_compare, c35_literal_escapes and
  min_str_literal_U_escape changed from diff to ok (escapes). min_str_literal_N_escape changed from diff to reject
  (`\N{name}`, rejected on purpose). No other changes. real-udfs: ok 174, as in E214.
- The first regression run showed bigquery_docs_parse_email and quotebank_most_common_name as rejected: the union
  test in `_nes_result_bytes` came before the `__nes_str__` test, and json.Value is a Union. Fixed before the final
  run. g4 then needed the static False of hasattr on a union.

## Open

- kubeflow_extract_domains needs a JSON `Value` where a str is expected, and a NameError at run time for `re`.
- `\N{name}` escapes.
- The real-udfs suite runs without CPython's library path, so the urllib.parse UDFs count as rejected there. The
  urllib suite is the measurement for them.
