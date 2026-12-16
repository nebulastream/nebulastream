# UDFBench scalar UDFs rewritten for Tuplex 0.3.6 (E200)

Tuplex 0.3.6 compiles none of the 25 UDFBench scalar UDFs unchanged (E199): it cannot parse the type annotations,
and with them removed, 18 UDFs crash its parser on `try/except`. This folder holds hand rewrites into the Python
subset that Tuplex compiles. They answer one question: how fast does Tuplex run these UDFs once they compile?

Rules of the rewrites:

- One file per UDF, `<name>.py`, with only the UDF (same name, same parameters, `self` included) and `EXCEPT`, the
  value of the original's `except` branch. Each file starts with the list of its changes against the original and
  the reason for each change.
- Only changes that Tuplex forces. Code that Tuplex compiles stays as in the original, also where it is slow.
- No hand-written replacement of a library (json, collections, heapq, set, sorted, re.findall). Such a rewrite would
  measure the replacement, not the UDF. The UDFs that need one are listed below as not rewritten.
- `check_rewrites.py` checks each rewrite against its original in CPython on all ASCII input rows. All 13 give the
  same result on every row. No row raises on this data, so the `EXCEPT` functions are not used here.

Changes that apply to all rewrites:

| Change | Reason (evidence) |
|---|---|
| `try/except` removed; the except value is `EXCEPT`, attached with `.resolve(Exception, EXCEPT)` | Tuplex has no syntax tree node for `try` and crashes (E199). `resolve()` is Tuplex's way to give an exception row a value. In the 13 originals, the code outside the `try` cannot raise, so every row gets the same value. |
| Type annotations removed | The parser refuses `-> T` ("no support for error annotations", `ASTBuilderVisitor.cc:790`). It accepts parameter annotations, but the query then fails with "not yet supported" (`probe/annotations.py`). |
| Only ASCII input rows | Tuplex fails the whole query on a non-ASCII string (E199). `tuplex_case.py` leaves such rows out and records their number. |

## Rewritten (13)

| UDF | Further changes |
|---|---|
| cleandate, converttoeuro, extractclass, extractcode, extractday, extractfunder, extractid, extractmonth, extractyear, log_10 | none |
| lowerize | unused `import json` removed |
| extractprojectid | `re.findall(P, s)[0]` is `re.search(P, s).group(0)`: Tuplex's `re` has only `search` and `sub`. No match returns `''` directly, where the original raises IndexError and returns `''` from its except branch. |
| filterstopwords | The stop word `set` is a string of the 2933 ASCII stop words between spaces, and the test is a substring search: Tuplex has no `set`, and `in` on a dict fails in its code generation (`probe/probes.py` p_dict_in). The comprehension with `if` is a loop that builds the string (Tuplex runs a comprehension with `if` in CPython, and `[]` has no type). `k!=''` is `len(k) > 0` (no `!=` on strings, `probe/strings.py`). The substring search is about 50 times slower than the set lookup in CPython: this rewrite is slower by design of the workaround. |

## Not rewritten (12)

| UDF | What it needs that Tuplex 0.3.6 does not have (evidence) |
|---|---|
| addnoise | `random.gauss`: Tuplex's `random` has only `choice`, a call of `gauss` crashes (probe p_random_gauss). Nested function with default arguments (tracer: "no nested functions supported"). The results are random, so no row-by-row check is possible. |
| clean | `json.loads`, `json.dumps`, `sorted` (not in Tuplex's builtins, probe p_sorted), nested functions |
| frequentterms | `collections.Counter`, `heapq.nlargest(key=…)`, writing into a dict ("dict in TraceVisitor.cc not yet supported", probe p_dict_set), keyword arguments |
| jaccard | `json.loads`, `set`, `type(x) == list`, `tuple(x)` |
| jpack | `json.dumps` of a list of words. On ASCII rows a hand-written encoder (escape `"`, `\` and control characters with `str.replace`) would do, but that is a replacement of the library. |
| jsoncount | `json.loads` to count the elements of a JSON array |
| jsonparse | `json.loads`, `isinstance` (crashes, probe p_isinstance), `dict.get` |
| jsort | `json.loads`, `json.dumps`, `sorted` |
| jsortvalues | `json.loads`, `json.dumps`, `sorted`, nested function |
| keywords | `re.compile(...).findall`: Tuplex's `re` has only `search` and `sub`, and its match object has no `end()` (probe p_re_group_end), so a loop of `search` over the rest of the string cannot be written either |
| removeshortterms | `json.loads`, `json.dumps`, nested function, comprehension with `if` |
| stem | Porter2 stemmer: `re.compile(...).match(word, pos)`, `re.sub` with groups, many nested functions, dicts and tuples |

## Probe

`probe/` holds the small functions that show which constructs Tuplex compiles (one process per probe, because some
crash it): `probes.py` with `run_probe.py NAME...`, and `annotations.py`, `strings.py` with `run_annotations.py MODULE NAME`.
The output of the E200 run is in `nes-python-udf/benchmark/results/E200/probe.txt`.
