# Delta debugging over the top-level statements of xp_orig.py: keeps the smallest set for which case b1 still shows the
# string corruption (diff "invalid UTF-8" or crash).
import ast, json, os, subprocess, sys
S = os.path.dirname(os.path.abspath(__file__))
src = open(os.path.join(S, "xp_orig.py")).read().splitlines(keepends=True)
tree = ast.parse("".join(src))
segs = []
for n in tree.body:
    start = min([n.lineno] + [d.lineno for d in getattr(n, "decorator_list", [])])
    segs.append((start - 1, n.end_lineno))
cache = {}
def test(keep):
    key = tuple(keep)
    if key in cache:
        return cache[key]
    text = "".join("".join(src[a:b]) for a, b in (segs[i] for i in keep))
    open(os.path.join(S, "lib", "xp.py"), "w").write(text)
    out = subprocess.run([os.path.join(S, "run.sh"), "b1"], capture_output=True, text=True).stdout.strip()
    bad = (" diff ERROR invalid UTF-8" in out) or (" crash" in out)
    cache[key] = bad
    print(len(keep), "BAD" if bad else "ok ", out[:120].replace("\n", " "), flush=True)
    return bad
cur = list(range(len(segs)))
assert test(cur)
n = 2
while len(cur) >= 2:
    chunk = (len(cur) + n - 1) // n
    parts = [cur[i:i + chunk] for i in range(0, len(cur), chunk)]
    reduced = False
    for p in parts:
        comp = [i for i in cur if i not in p]
        if comp and test(comp):
            cur, n, reduced = comp, max(n - 1, 2), True
            break
    if not reduced:
        if n >= len(cur):
            break
        n = min(len(cur), n * 2)
json.dump(cur, open(os.path.join(S, "ddmin_result.json"), "w"))
open(os.path.join(S, "xp_min.py"), "w").write("".join("".join(src[a:b]) for a, b in (segs[i] for i in cur)))
print("DONE", len(cur), "of", len(segs))
