# A dict that is iterated as a dict, then replaced by a list on one path and returned (merge variable).
def f(text):
    counts = {}
    for c in text:
        counts[c] = counts.get(c, 0) + 1
    total = 0
    for k in counts:
        total += counts[k]
    if total > 2:
        counts = sorted(counts.items())
    return str(counts) + str(total)
