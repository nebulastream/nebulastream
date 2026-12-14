# /// script
# dependencies = ["matplotlib"]
# ///
"""E190: phases and probes per UDF, debug information on and off (mean, min-max of the measured runs); chart phases.png."""
import collections, json, statistics as st, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

NAMES = ["small", "title", "re", "numpy", "numpy again", "title again", "small again"]
GROUPS = {
    "stdlib load": ["stdlib load"],
    "parse + type check": ["parse + type check"],
    "Codon IR passes": ["Codon IR passes"],
    "LLVM IR": ["LLVM IR", "strip all debug info"],
    "link base": ["link base"],
    "link other + remove unused": ["link other", "remove unused"],
    "LLVM O1": ["LLVM O1", "strip debug info"],
    "restore": ["restore"],
    "extend base": ["extend base"],
    "bitcode + cleanup": ["Codon bitcode write", "read bitcode", "NES cleanup", "bitcode write"],
    "other": ["prepare", "write debug source"],
}
COLORS = ["#7f7f7f", "#2f6fd6", "#e8663d", "#1fb589", "#0e7a5a", "#9ad9c4", "#e9a400", "#e77fa6", "#6b52d6", "#c4a07a", "#cccccc"]


def load(mode):
    rows = [json.loads(l) for l in open(f"order_{mode}.jsonl")]
    by = collections.defaultdict(list)
    for r in rows:
        if not r["warmup"] and r["exit"] == 0:
            by[r["process_index"]].append(r)
    return by


def group(r, g):
    return sum(r["phases_ms"].get(p, 0) for p in GROUPS[g])


def main():
    data = {m: load(m) for m in ("on", "off")}
    summary = {}
    for m, by in data.items():
        for i in range(1, 8):
            rs = by[i]
            entry = {"runs": len(rs), "total": [r["total_ms"] for r in rs], "unlisted": [r["unlisted_ms"] for r in rs]}
            for g in GROUPS:
                entry[g] = [group(r, g) for r in rs]
            for k in rs[0]["probes"]:
                entry["probe: " + k] = [r["probes"].get(k, 0) for r in rs]
            for s in rs[0]["module_sizes"]:
                entry[f"size {s['stage']}"] = [f"{s['functions']}/{s['instructions']}"]
            for k in ("codon_ir_nodes", "base_bitcode_bytes", "pipeline_bitcode_bytes", "needed_base_cells"):
                entry[k] = [r[k] for r in rs]
            summary[f"{m} {i}"] = entry
    for key in summary["on 1"]:
        if key == "runs":
            continue
        if key.startswith("size"):
            print(key.ljust(48), " | ".join(f"{summary[f'{m} {i}'][key][0]:>12}" for m in ("on", "off") for i in range(1, 8)))
            continue
        cells = []
        for m in ("on", "off"):
            for i in range(1, 8):
                v = summary[f"{m} {i}"].get(key, [0])
                cells.append(f"{st.mean(v):7.1f}[{min(v):.0f}-{max(v):.0f}]")
        print(key[:48].ljust(48), " ".join(c.rjust(17) for c in cells))
    json.dump(summary, open("summary.json", "w"), indent=1)

    fig, axes = plt.subplots(1, 2, figsize=(15, 6.2), gridspec_kw={"width_ratios": [1.4, 1]})
    for ax, limit in zip(axes, (None, 1.6)):
        y = 0
        ticks, labels = [], []
        for i in range(1, 8):
            for m, offset in (("on", 0), ("off", 0.38)):
                entry = summary[f"{m} {i}"]
                left = 0
                for g, color in zip(GROUPS, COLORS):
                    w = st.mean(entry[g]) / 1000
                    ax.barh(-(y + offset), w, left=left, height=0.34, color=color, edgecolor="white", linewidth=0.6,
                            label=g if (i == 1 and m == "on" and limit is None) else None)
                    left += w
                total = st.mean(entry["total"]) / 1000
                shown = min(total, limit) if limit else total
                text = f"{total:.2f} s"
                if limit and total > limit:
                    ax.text(limit - 0.01, -(y + offset), text + " →", va="center", ha="right", fontsize=8, color="white")
                else:
                    ax.text(shown + 0.02, -(y + offset), text, va="center", fontsize=8)
            ticks += [-y, -(y + 0.38)]
            labels += [f"{NAMES[i - 1]}, debug info on", "debug info off"]
            y += 1
        ax.set_yticks(ticks, labels, fontsize=8)
        if limit:
            ax.set_xlim(0, limit)
            ax.set_xlabel("seconds (zoom: up to 1.6 s)")
        else:
            ax.set_xlabel("seconds (full scale)")
        ax.grid(axis="x", color="#dddddd")
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    axes[0].legend(fontsize=8, loc="lower right", frameon=False)
    runs = min(summary[f"{m} {i}"]["runs"] for m in ("on", "off") for i in range(1, 8))
    fig.suptitle(f"Codon compile time per UDF, by phase, LLVM debug information on and off (7 compiles in one worker, mean of {runs} runs)")
    fig.tight_layout()
    fig.savefig("phases.png", dpi=130)


if __name__ == "__main__":
    main()
