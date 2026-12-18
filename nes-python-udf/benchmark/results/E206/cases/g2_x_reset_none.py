# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
def f(s):
    global _c
    if _c is None:
        _c = {s: 1}
    n = len(_c)
    _c = None
    return str(n)
