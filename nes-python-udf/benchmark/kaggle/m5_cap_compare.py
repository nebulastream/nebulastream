# Milestone M5: runs with a limit for det2's input size (M5_DET2_MAX_PIXELS) against the one without: per video the share of the labelled helmets
# found (IoU >= 0.35) and found with the right label, and the frame rate (from the traces) over the second half and in the slowest 500 frames of it.
# Usage: python3 m5_cap_compare.py RUN_DIR [RUN_DIR ...]   (the first is the reference)
import collections, csv, glob, sys
truth = collections.defaultdict(dict)
for r in csv.DictReader(open("/data-ssd/lukas/kaggle-nfl/competition/train_labels.csv")):
    v, f = r["video_frame"].rsplit("_", 1); truth[v].setdefault(f, []).append((r["label"], int(r["left"]), int(r["width"]), int(r["top"]), int(r["height"])))
def iou(a, b):
    i = max(0, min(a[1] + a[2], b[1] + b[2]) - max(a[1], b[1])) * max(0, min(a[3] + a[4], b[3] + b[4]) - max(a[3], b[3])); return i / (a[2] * a[4] + b[2] * b[4] - i)
def quality(directory):
    rows = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in csv.reader(open(directory + "/nes_stitched_all.csv")):
        if r[0] != "video_frame": v, f = r[0].rsplit("_", 1); rows[v][f].append((r[1], *map(int, r[2:6])))
    out = {}
    for v in rows:
        n = found = right = 0
        for f, labelled in truth[v].items():
            for b in labelled:
                n += 1; best = max(rows[v].get(f, []), key=lambda x: iou(x, b), default=None)
                if best and iou(best, b) >= 0.35: found += 1; right += best[0] == b[0]
        out[v] = (found / n, right / n)
    return out
def rate(directory):
    e = max((sorted(float(r["end"]) for r in csv.DictReader(open(f)) if r["kind"] == "infer" and int(r["rows"]) > 0)
             for f in glob.glob(directory + "/trace/head*.csv") + glob.glob(directory + "/trace/mapper-*.csv")), key=lambda e: e[-1])
    h = len(e) // 2; return (len(e) - 1 - h) / (e[-1] - e[h]), min(500 / (e[i + 500] - e[i]) for i in range(h, len(e) - 500, 50))
results = [(d, quality(d), rate(d)) for d in sys.argv[1:]]
for d, q, (mean, slow) in results:
    print(f"{d.split('/')[-1]:44} found {sum(a for a, _ in q.values()) / len(q):.4f} right label {sum(b for _, b in q.values()) / len(q):.4f} | second half {mean:.1f} frames/s, slowest 500 frames {slow:.1f}")
reference = results[0][1]
print("videos that lose more than 1% of the right labels in a run (right labels: " + " / ".join(d.split("/")[-1] for d, _, _ in results) + ")")
for v in sorted(reference):
    if any(reference[v][1] - q[v][1] > 0.01 for _, q, _ in results[1:]): print(" ", v, " / ".join(f"{q[v][1]:.3f}" for _, q, _ in results))
