# /// script
# requires-python = ">=3.11"
# dependencies = ["matplotlib"]
# ///
"""E204: time per row of the parts of the slow Tuplex benchmark UDFs (variants/e204_parts.py), Codon (Patched) against
CPython 3.11, from parts.jsonl (price_full from parts_price_full.jsonl). Writes parts.png. Run: uv run chart.py"""
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

HERE = os.path.dirname(os.path.abspath(__file__))
INK, MUTED, GRID, CODON, CPYTHON = "#0b0b0b", "#52514e", "#e1e0d9", "#2a78d6", "#8a8984"
LABELS = {
    "zip_full": "'%05d' % int(row['postal_code'])  (whole UDF)", "zip_dict": "dict of the row, lookup",
    "zip_int": "int(s)", "zip_percent": "'%05d' % n", "zip_zfill": "str(int(s)).zfill(5)",
    "time_full": "'{:02}:{:02}'.format(...)  (whole UDF)", "time_format_one": "'{:02}'.format(n)",
    "time_fstring": "f'{a:02}:{b:02}'", "time_str_concat": "str(a).zfill(2) + ':' + str(b).zfill(2)", "time_str": "str(n)",
    "price_full": "int(re.sub('[^0-9.]*', '', row['price']))  (whole UDF)", "price_sub": "re.sub('[^0-9.]*', '', s)",
    "price_sub_plus": "re.sub('[^0-9.]+', '', s)", "price_loop": "loop over characters",
    "defunct_full": "dict of the row + compare  (whole UDF)", "defunct_dict_only": "dict of the row only",
    "defunct_nodict": "compare without dict",
    "cap_full": "string.capwords(s)  (whole UDF)", "cap_split_join": "' '.join(w.capitalize() ...)",
    "cap_split": "s.split()", "cap_capitalize": "s.capitalize()",
}
ORDER = ["time_full", "time_format_one", "time_fstring", "time_str_concat", "time_str",
         "zip_full", "zip_percent", "zip_zfill", "zip_int", "zip_dict",
         "price_full", "price_sub", "price_sub_plus", "price_loop",
         "defunct_full", "defunct_dict_only", "defunct_nodict",
         "cap_full", "cap_split_join", "cap_split", "cap_capitalize"]


def main():
    rows = {}
    for name in ("parts.jsonl", "parts_price_full.jsonl"):
        for line in open(os.path.join(HERE, name)):
            r = json.loads(line)
            if "codon_ns" in r:
                rows[r["function"]] = r
    names = [n for n in ORDER if n in rows]
    fig, ax = plt.subplots(figsize=(9.5, 0.34 * len(names) + 2.0), dpi=160)
    y, ticks, labels, group = 0, [], [], None
    for n in names:
        if group is not None and n.split("_")[0] != group:
            y += 0.6
        group = n.split("_")[0]
        r = rows[n]
        ax.barh(y - 0.2, r["cpython_ns"], height=0.38, color=CPYTHON)
        ax.barh(y + 0.2, r["codon_ns"], height=0.38, color=CODON)
        ax.text(max(r["cpython_ns"], r["codon_ns"]) * 1.08, y, f"{r['codon_ns'] / r['cpython_ns']:.2f}× CPython time",
                va="center", fontsize=7, color=MUTED)
        ticks.append(y)
        labels.append(LABELS[n])
        y += 1
    ax.set_yticks(ticks, labels, fontsize=7.5, color=INK)
    for tick, n in zip(ax.get_yticklabels(), names):
        if n.endswith("_full"):
            tick.set_fontweight("bold")
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.set_xlim(20, 30000)
    ax.set_xlabel("Time per row in ns (log scale)", color=MUTED, fontsize=8.5)
    ax.tick_params(axis="x", colors=MUTED, labelsize=8)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.legend(handles=[Patch(color=CODON, label="Codon (Patched)"), Patch(color=CPYTHON, label="CPython 3.11")],
              loc="lower right", frameon=False, fontsize=8, labelcolor=INK)
    fig.suptitle("Where Codon (Patched) loses time in five Tuplex benchmark UDFs", x=0.01, ha="left", fontsize=12, color=INK)
    ax.set_title("Each UDF (bold) and its parts, on the rows of the UDF. Format specs, '%' and re.sub are slower\n"
                 "than CPython. The same results with zfill or a loop take 0.3 to 0.44 of the CPython time.",
                 loc="left", fontsize=8.5, color=MUTED)
    fig.tight_layout()
    fig.savefig(os.path.join(HERE, "parts.png"))


if __name__ == "__main__":
    main()
