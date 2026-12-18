# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_n = None
def f(s):
    global _n
    if _n is None:
        _n = 32
    return s + str(_n)
