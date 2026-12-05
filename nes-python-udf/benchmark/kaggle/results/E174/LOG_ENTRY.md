## E174: order of Codon compiles in one process (2026-12-05)

**Index row.** E174 | 2026-12-05 | Codon compile time of each UDF in one worker process, two orders: first numpy UDF 7.0-7.8 s, second 1.2-1.3 s; stdlib setup only in the first | 46df567405 + E174 files | order.png

**Question.** In one worker process, the first numpy UDF compiled much more slowly than the second, and the first UDF of a process more slowly than the next. Which phases cause this, and are the values stable?

**Setup.** NES 46df567405 (systest built at 591f03242b, same NES code), relwithdebinfo. One systest process per run (`results/E174/run.py`), CPUs 8-11, compile cache off, PYTHON_COMPAT. The test files `small_first.test` and `numpy_first.test` register the UDFs with CREATE FUNCTION in this order (each compiles at registration):
- small_first: empty, empty2, numpy_small, numpy_small2, numpy_lsa, empty (again)
- numpy_first: numpy_small, numpy_small2, empty, empty2
Cases in `cases/compile` (empty2 and numpy_small2 are new: a second UDF of each kind). 1 warm-up and 5 measured runs per order (`order.jsonl`, `order.log`). In the runs, the query of numpy_first expected the wrong value ("1" instead of "12.0", fixed afterwards); the compiles are not affected.

**Result** (mean of 5 runs, every value within ±0.04 s):

| Position | small_first | numpy_first |
|---|---|---|
| 1 | empty 1.53 s (stdlib setup 0.87, parse 0.23, base 0.11) | numpy_small 7.76 s (setup 0.85, parse 2.72, base 2.87) |
| 2 | empty2 0.85 s (parse 0.23, LLVM optimize 0.25) | numpy_small2 1.24 s (parse 0.12) |
| 3 | numpy_small 6.97 s (parse 2.74, base 2.89) | empty 0.45 s (parse 0.03) |
| 4 | numpy_small2 1.30 s (parse 0.11) | empty2 0.66 s (parse 0.04) |
| 5 | numpy_lsa 2.69 s (parse 0.37, base 0.56 for SciPy) | |
| 6 | empty again 0.56 s (parse 0.03) | |

**Explanation.**
- The first UDF of a process pays the stdlib setup (0.87 s). Later UDFs do not.
- The first numpy UDF pays for numpy twice: parse and type check for the UDF (2.7 s), then the import into the base state (2.9 s). A later numpy UDF does neither, so it takes 1.2-1.3 s instead of 7.0 s. numpy_lsa imports SciPy modules that are not yet in the base state, so it pays 0.56 s for them.
- Small UDFs type check in 0.23 s before numpy is in the base state and in 0.03 s after it. Restore removes the stdlib functions that a UDF makes concrete (str, int, format). The likely reason is that numpy's top-level code in the base state already made them concrete. This was not checked directly.
- In exchange, every UDF after numpy needs about 0.15 s more for LLVM IR and link (0.06 s before, 0.20 s after), because the base module is larger (the cost found when "numpy in base state" was tried on 2026-11-18).
- empty2 needs 0.25 s of LLVM optimize in both orders and empty needs 0.05-0.07 s. That comes from the case (str.upper), not from the order.

**Not covered.** The realized functions in the base state were not counted, so the explanation of the faster type check is not proven.
