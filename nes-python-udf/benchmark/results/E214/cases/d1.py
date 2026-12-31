# A record field that changes from a set to a list (tlhop_parser_cpe).
def f(text):
    results = {}
    for w in text.split(","):
        if w not in results:
            results[w] = {"name": w, "n": len(w), "tags": set()}
        results[w]["tags"].add(w.upper())
    for k in results:
        results[k]["tags"] = sorted(list(results[k]["tags"]))
    return str([v for v in results.values()])
