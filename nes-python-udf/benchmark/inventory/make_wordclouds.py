# /// script
# dependencies = ["wordcloud", "matplotlib"]
# ///
"""Word clouds of the imports in the ML and real-world UDF sets.

Size = number of UDFs that import the module (directly or via local helper modules).
Blue = third-party library, gray = Python standard library.
ML: the Kaggle UDFs and the verbatim level (published model-card code); ports import numpy only.
Per-case data modules (vocabularies, label lists) and NES helper modules are left out.
"""
import collections, csv, sys
from wordcloud import WordCloud

inv, out = sys.argv[1], sys.argv[2]
rows = list(csv.DictReader(open(inv)))
ML_LIBS = {"numpy", "transformers", "torch", "PIL", "joblib", "pandas", "timm", "scipy"}
BLUE, GRAY = "#2a6fdb", "#8a8f98"

def split(v):
    return [d.strip() for d in v.replace(";", ",").split(",") if d.strip()]

def counts(sel, keep_tp=lambda d: True):
    tp, sl = collections.Counter(), collections.Counter()
    for r in sel:
        tp.update(d for d in set(split(r["deps_third_party"])) if keep_tp(d))
        sl.update(set(split(r["deps_stdlib"])))
    return tp, sl

def render(tp, sl, name):
    freq = {**sl, **tp}
    if not freq: return
    kind = {**{k: GRAY for k in sl}, **{k: BLUE for k in tp}}
    wc = WordCloud(width=1600, height=900, background_color="white", prefer_horizontal=1.0,
                   relative_scaling=0.6, min_font_size=14, margin=6, random_state=7,
                   color_func=lambda w, **_: kind[w]).generate_from_frequencies(freq)
    wc.to_file(f"{out}/{name}.png")
    with open(f"{out}/{name}.tsv", "w") as f:
        for k, v in sorted(freq.items(), key=lambda x: -x[1]):
            f.write(f"{k}\t{'third-party' if k in tp else 'stdlib'}\t{v}\n")
    print(name, "tp:", tp.most_common(), "stdlib:", sl.most_common(8))

sel = [r for r in rows if (r["set"] == "ml" and r["level"] == "verbatim") or r["set"] == "kaggle"]
tp, sl = counts(sel, lambda d: d in ML_LIBS)
render(tp, collections.Counter(), "wordcloud_ml_libraries")
sel = [r for r in rows if r["set"] == "real"]
tp, sl = counts(sel)
render(tp, collections.Counter(), "wordcloud_real_libraries")
render(collections.Counter(), sl, "wordcloud_real_stdlib")
