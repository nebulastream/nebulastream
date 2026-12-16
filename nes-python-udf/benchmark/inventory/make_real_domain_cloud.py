# /// script
# dependencies = ["wordcloud", "matplotlib"]
# ///
"""Word cloud of the third-party libraries in the real-world UDFs, colored by domain (Okabe-Ito colors)."""
import csv, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from wordcloud import WordCloud

counts = {k: int(v) for k, _, v in csv.reader(open(sys.argv[1]), delimiter="\t")}
DOMAIN = {
    "Geo": ["shapely", "h3", "pyproj", "haversine", "osgeo"],
    "Text and codes": ["rure", "jellyfish", "phonenumbers", "unidecode", "pythainlp", "thefuzz", "ua_parser",
                       "user_agents", "usaddress", "defusedxml", "pycountry"],
    "Date and time": ["arrow", "dateutil", "pytz"],
    "Numeric and statistics": ["scipy", "numpy", "pandas"],
    "Framework wrapper": ["apache_beam", "pyflink", "pulsar"],
}
COLOR = {"Geo": "#0072B2", "Text and codes": "#D55E00", "Date and time": "#009E73",
         "Numeric and statistics": "#CC79A7", "Framework wrapper": "#8A8F98"}
lib_dom = {l: d for d, ls in DOMAIN.items() for l in ls}
missing = set(counts) - set(lib_dom)
assert not missing, missing
wc = WordCloud(width=1600, height=900, background_color="white", prefer_horizontal=1.0, relative_scaling=0.6,
               min_font_size=14, margin=6, random_state=7,
               color_func=lambda w, **_: COLOR[lib_dom[w]]).generate_from_frequencies(counts)
fig = plt.figure(figsize=(16, 10.2), dpi=100)
ax = fig.add_axes([0, 0.1, 1, 0.9]); ax.imshow(wc, interpolation="bilinear"); ax.axis("off")
handles = [Patch(color=COLOR[d], label=f"{d} ({sum(counts.get(l, 0) for l in DOMAIN[d])} UDF imports)") for d in DOMAIN]
fig.legend(handles=handles, loc="lower center", ncol=3, frameon=False, fontsize=15)
fig.savefig(sys.argv[2], facecolor="white")
for d, ls in DOMAIN.items():
    print(d, sum(counts.get(l, 0) for l in ls), [l for l in ls if l in counts])
