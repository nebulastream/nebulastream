# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_cache = None

def f(s):
    global _cache
    if _cache is None:
        _cache = {"ab": "x"}
    return _cache.get(s, "?")
