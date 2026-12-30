# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"]]
# codon-fuzz-rows: 0
def h(x: str, y: str = "q"):
    return x + y
def g(s, b=None):
    if b is None:
        b = 'strict'
    return h(s, b)
def f(s):
    return g(s)
