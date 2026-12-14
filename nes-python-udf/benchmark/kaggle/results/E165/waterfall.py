# /// script
# dependencies = ["matplotlib", "numpy"]
# ///
# E165: the steps of the query as a waterfall per UDF execution, once for the parts of the video where the query keeps up and once for those where
# it does not, because the launch thread creates execution contexts for new input shapes (launch_stalls.py; OVERLOAD, the frames that arrive late, the same in all runs, see lateness_*.txt). Needs windows_*.json of lateness.py.
# Usage: waterfall.py REPORT_ROOT
import json, re, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

source = open("steps.py").read()
exec(source[source.index("STEPS = ["):source.index("RUNS = [")])
NAMES = ["Frame waits until the query reads it"] + [n for n, *_ in STEPS]
NAMES[1] = "Video source: decoder holds and decodes the frame"
# The UDFs in each step by name, from the plan of the INLINE run (t.*.plan): a step is one compiled pipeline, the UDFs in it are fused.
NAMES = [{
    "UDFs: size of the second image": "UDFs: stage2_hw, map_size, stage2_gh, stage2_gw",
    "UDFs: helmets of model S": "UDFs: helmets7 (model S), stage2_gh, stage2_gw",
    "UDFs: helmets of model M": "UDF: helmets7 (model M)",
    "UDF: boxes for head 1": "UDF: mapper_boxes7 (head 1)",
    "UDF: boxes for head 2": "UDF: mapper_boxes7 (head 2)",
    "UDFs: pack the results of the frame": "UDFs: pack_one, pack_add (4 columns each)",
    "Join with the player tracking, collect the window": "Join with the player tracking, collect_window (add)",
    "Tracking UDF: registration, tracker, assignment": "Tracking UDFs: collect_window (result), assign_window, explode_submission",
}.get(name, name) for name in NAMES]
OVERLOAD = lambda frame: frame < 4900 or 6300 <= frame < 7700  # with the time in which the query catches up
RUNS = [("inline", "Inline (Codon), 8 threads"), ("ft", "In process (free-threaded CPython), 16 threads"), ("oop", "Separate processes (CPython, shared memory), 16 threads")]
KINDS = {"Video": ("Video source", "#d9a23a"), "Model": ("Model on the GPU", "#b84a86"), "UDF": ("UDFs", "#2f8f6b"), "Tracking": ("Tracking UDF", "#d9774f")}
color_of = lambda name: next((c for k, (_, c) in KINDS.items() if name.startswith(k)), "#3b7dd8")
WAIT, TRACKING = "#cfcdc6", next(i for i, n in enumerate(NAMES) if n.startswith("Tracking"))


def steps(run):
    data = json.load(open(f"{sys.argv[1]}/E165_live_{run}/report/analysis.json"))["data"]
    of = {p: i + 1 for i, (_, worker, processes) in enumerate(STEPS) for p in (processes if run == "oop" else worker)}
    late, stages, windows = json.load(open(f"windows_{run}.json")), data["stages"], {}
    for chain in data["chains"]:
        if chain[1] not in windows or sum(s[2] for s in chain[5]) > sum(s[2] for s in windows[chain[1]][5]): windows[chain[1]] = chain
    groups = {False: [], True: []}
    for start, chain in windows.items():
        if str(start) not in late or not any(" P2 " in stages[s[0]] for s in chain[5]): continue
        frame, behind, _ = late[str(start)]
        row = np.zeros((len(NAMES), 2)); row[0, 1] = max(behind, 0) * 1000
        for stage, node, us in chain[5]:
            name = stages[stage]; place = int(re.search(r"(\d+)$", data["nodes"][node])[1]); found = re.search(r" P(\d+)", name)
            key = int(found[1]) if found else "source" if place == 2 else place
            row[of[key], 0 if re.match(r"exec |dispatch |source fill|model run|UDF process run|UDF calls", name) else 1] += us / 1000
        groups[OVERLOAD(frame)].append(row)
    return {k: (np.mean(v, axis=0), len(v)) for k, v in groups.items()}


results = {run: steps(run) for run, _ in RUNS}
for overload, title, limit, unit, out in ((False, "When the query keeps up with the live video", 450, 1, "waterfall_normal.png"),
                                          (True, "When model calls stall on new image sizes, and while the query catches up", 11000, 1000, "waterfall_overload.png")):
    fig, axes = plt.subplots(3, 1, figsize=(11, 16.5), dpi=130, gridspec_kw={"hspace": .22})
    for ax, (run, label) in zip(axes, RUNS):
        table, count = results[run][overload]; at = 0.0
        print(f"\n{title} | {label} | {count} windows | before the tracking {table[:TRACKING].sum():.0f} ms, of it waiting {table[:TRACKING, 1].sum():.0f}, tracking {table[TRACKING].sum():.0f}, all {table.sum():.0f}")
        for y, (name, (work, wait)) in enumerate(zip(NAMES, table)):
            print(f"   {name:52} {work:9.1f} {wait:9.1f}")
            ax.axhline(y, color="#eeece6", lw=.8, zorder=0)
            if y and at < limit: ax.plot([at, at], [y - .65, y - .35], color="#999", lw=.7, zorder=1)
            ax.barh(y, min(wait, max(limit - at, 0)), left=min(at, limit), color=WAIT, height=.7, zorder=2)
            ax.barh(y, min(work, max(limit - at - wait, 0)), left=min(at + wait, limit), color=color_of(name), height=.7, zorder=2)
            end = at + wait + work
            if y == TRACKING:
                ax.annotate("", (limit * 1.03, y), (limit * .985, y), arrowprops={"arrowstyle": "-|>", "color": color_of(name), "lw": 2}, annotation_clip=False)
                ax.text(min(at, limit) + limit * .008, y, f"{(work + wait) / 1000:.1f} s", va="center", color="white", fontweight="bold", fontsize=10, zorder=3)
            elif y < TRACKING:
                text = f"{(work + wait) / 1000:.1f} s" if work + wait >= 1000 else f"{work + wait:.0f} ms" if work + wait >= 1 else "<1 ms"
                ax.text(end + limit * .006, y, text, va="center", fontsize=9, color="#333", zorder=3)
            at = end
        ax.set_yticks(range(len(NAMES)), NAMES, fontsize=9.5); ax.set_ylim(len(NAMES) - .4, -.7); ax.set_xlim(0, limit)
        if unit == 1000: ax.set_xticks(range(0, limit + 1, 1000), range(0, limit // 1000 + 1))
        ax.set_title(f"{label}:  {table[:TRACKING].sum() / 1000:.2f} s before the tracking + {table[TRACKING].sum() / 1000:.1f} s tracking", loc="left", fontsize=11, fontweight="bold")
        for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
        ax.tick_params(axis="y", length=0)
    axes[-1].set_xlabel(("Milliseconds" if unit == 1 else "Seconds") + " since the frame was due in the live video. Mean per window; the tracking runs beyond the axis", fontsize=10)
    legend = [("Waiting", WAIT)] + list(KINDS.values()) + [("Other operators", "#3b7dd8")]
    axes[0].legend([plt.Rectangle((0, 0), 1, 1, color=c) for _, c in legend], [n for n, _ in legend], loc="upper right", fontsize=9, framealpha=1, edgecolor="#ddd")
    fig.suptitle(title, x=.125, y=.915, ha="left", fontsize=14, fontweight="bold"); fig.savefig(out, bbox_inches="tight")
