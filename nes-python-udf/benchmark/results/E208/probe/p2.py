# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"]]
# codon-fuzz-rows: 0
def g(s, a=None, b=None):
    if a is None:
        a = 'x'
    if b is None:
        b = 'y'
    return s + a + b
def f(s):
    return g(s)
