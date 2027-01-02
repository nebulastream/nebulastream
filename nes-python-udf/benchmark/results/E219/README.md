# E219: causes of the 40 real-UDF rejects

Input: the E218 regression result (results/E218/psi-null-real-udfs-codon.jsonl, NES 8ae2377488, fork 25086057). No new
run. Each reject was sorted by its compiler message and the source line it names. causes.tsv has one row per UDF.

| Group | UDFs | What a fix needs |
|---|---|---|
| library | 19 | a module or function that Codon does not have (strptime, struct, difflib, xml, pandas, scipy, ...) |
| ok with urllib | 9 | nothing: urllib.parse is not in this suite, the urllib suite has these 9 as ok |
| other Codon | 3 | list splat into `*args`, an annotation that CPython ignores, `eval` |
| NES runtime | 3 | `print` (seq_print_full) in the NES ABI (2), an unhoisted function-local import (1) |
| empty container | 2 | element type of `[]` from a later use (append in a lambda, `values or []`) |
| Optional nesting | 2 | `Optional[Optional[T]]` and `Optional[Union[...]]` from several return paths |
| types as values | 1 | `isinstance(x, t)` with `t` from a dict |
| retyping | 1 | a class field that changes from JStr to str |

Only 1 reject is a retyping of the kind the union retry handles (babelfish_regex_orderpriority). A Dyn fallback for
retyping would fix at most that one. A Dyn fallback for "no single type" in general would also cover the 2 empty
container and the 2 Optional nesting cases (at most 5).
