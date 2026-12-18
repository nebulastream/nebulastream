# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
def g():
    global _c
    _c = 5
def f(s):
    return "none" if _c is None else "set"
