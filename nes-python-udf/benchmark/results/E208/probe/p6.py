# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"]]
# codon-fuzz-rows: 0
def g(s, b=None):
    if b is None:
        b = 'strict'
    return s.encode("utf-8", b).decode()
def f(s):
    return g(s)
