# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
_seen = _c is None
def f(s):
    global _c
    if _c is None:
        _c = [s]
    else:
        _c.append(s)
    return str(len(_c)) + str(_seen)
