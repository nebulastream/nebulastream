"""E185 addendum: the deepest recursion that works, in CPython and in plain GraalPy (run it with GraalPyMain.java), with the
default recursion limit and with 10000. depth() is the recursion of num_c14_recursion, one call per character."""
import sys
def depth(s, i=0):
    if i >= len(s):
        return 0
    return depth(s, i + 1)
def simple(n):
    return 0 if n == 0 else simple(n - 1)
def first_fail(f, arg):
    lo, hi = 1, 20000
    while lo < hi:
        mid = (lo + hi) // 2
        try:
            f(arg(mid)); lo = mid + 1
        except RecursionError:
            hi = mid
    return lo
for limit in (1000, 10000):
    sys.setrecursionlimit(limit)
    print("limit", limit, "depth(s) fails at len", first_fail(depth, lambda n: "a" * n), "simple fails at", first_fail(simple, lambda n: n))
