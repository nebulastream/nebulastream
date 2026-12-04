# E165: the windows of steps.py over the time of the run, with the wait before the tracking, and which stages hold it, in the parts of the video
# where frames arrive late and in the others. Usage: waits.py REPORT_ROOT
import collections, json, re, statistics as st, sys
TRACK = {"inline": "P27", "ft": "P27", "oop": "P98"}
for run in ("inline", "ft", "oop"):
    d = json.load(open(f"{sys.argv[1]}/E165_live_{run}/report/analysis.json"))["data"]; S = d["stages"]; w = {}
    for c in d["chains"]:
        if c[1] not in w or sum(s[2] for s in c[5]) > sum(s[2] for s in w[c[1]][5]): w[c[1]] = c
    v = [c for c in w.values() if any(" P2 " in S[s[0]] for s in c[5])]
    works = lambda n: re.match(r"exec |dispatch |source fill|model run|UDF process run|UDF calls", n)
    wait = lambda c: sum(s[2] for s in c[5] if not works(S[s[0]]) and not re.search(TRACK[run] + r"\b", S[s[0]])) / 1000
    print(f"== {run}: wait before the tracking: mean {st.mean(map(wait, v)):.0f}, median {st.median(map(wait, v)):.0f}, max {max(map(wait, v)):.0f} ms")
    bins = collections.defaultdict(list)
    for c in v: bins[int(c[1] / 15000)].append(wait(c))
    print("   per 15 s of the run, mean wait ms:", " ".join(f"{st.mean(bins[b]):.0f}" for b in sorted(bins)))
    order = sorted(v, key=wait); half = order[:len(order) // 2]; top = order[-len(order) // 5:]
    for name, part in (("calm half", half), ("worst fifth", top)):
        k = collections.Counter()
        for c in part:
            for s in c[5]:
                n = S[s[0]]
                if not works(n): k[n] += s[2] / 1000 / len(part)
        print(f"   {name}: " + "; ".join(f"{n} {x:.0f}" for n, x in k.most_common(9)))
