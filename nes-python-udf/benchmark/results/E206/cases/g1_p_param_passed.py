# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def g(s, x=None):
    if x is not None:
        return s + x.upper()
    return s
def f(s):
    return g(s, "z") + g(s)
