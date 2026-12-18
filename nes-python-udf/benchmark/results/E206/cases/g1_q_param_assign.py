# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def g(s, x=None):
    if x is None:
        x = "-"
    return s + x
def f(s):
    return g(s)
