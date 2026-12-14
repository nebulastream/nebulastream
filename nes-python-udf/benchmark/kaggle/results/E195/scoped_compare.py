# Compare two windows (pass-manager runs) of the scoped profile. Each sample goes to the innermost pass or analysis that
# ran at its time (scope.log, from scope.py) and to its leaf function. Usage: scoped_compare.py script.txt scope.log A B
import bisect, collections, re, sys
script, scope, wa, wb = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
events = [line.split(None, 2) for line in open(scope)]
windows, intervals, stack, opened = [], [], [], None
for e in events:
    t = float(e[0])
    if e[1] == "enable": opened = t
    elif e[1] == "disable" and opened is not None: windows.append((opened, t)); opened = None
    elif e[1] == "begin": stack.append((e[2].strip(), t))
    elif e[1] == "end":
        name, start = stack.pop(); intervals.append((start, t, name, len(stack)))
def window_of(t):
    for i, (a, b) in enumerate(windows, 1):
        if a <= t <= b: return i
def step_of(t):
    best = None
    for a, b, name, depth in intervals:
        if a <= t <= b and (best is None or depth > best[1]): best = (name, depth)
    return best[0] if best else "(between passes)"
# Time spent per step from the log (gdb overhead included, so only relative).
durations = collections.defaultdict(collections.Counter)
for a, b, name, depth in intervals:
    w = window_of(a)
    if w in (wa, wb): durations[w][name] += (b - a) * 1000
steps = collections.defaultdict(collections.Counter); leaves = collections.defaultdict(collections.Counter); total = collections.Counter()
pair = collections.defaultdict(collections.Counter)
for block in open(script).read().split("\n\n"):
    lines = block.strip().splitlines()
    if not lines or lines[0].startswith("gdb"): continue
    t = float(lines[0].split()[-1].rstrip(":")); w = window_of(t)
    if w not in (wa, wb): continue
    leaf = re.sub(r"\(.*$", "", lines[1].strip().split(None, 1)[1]) if len(lines) > 1 and len(lines[1].split(None, 1)) > 1 else "?"
    s = step_of(t); total[w] += 1; steps[w][s] += 1; leaves[w][leaf[:100]] += 1; pair[w][(s, leaf[:80])] += 1
print(f"windows {wa}, {wb}: samples {total[wa]}, {total[wb]}")
for title, d in (("per pass/analysis (samples)", steps), ("per leaf function", leaves), ("per pass and leaf", pair)):
    print(f"\n{title}: A B B-A")
    for k in sorted(set(d[wa]) | set(d[wb]), key=lambda k: -(d[wb][k] - d[wa][k]))[:15]:
        print(f"  {d[wa][k]:5d} {d[wb][k]:5d} {d[wb][k] - d[wa][k]:+5d}  {k}")
