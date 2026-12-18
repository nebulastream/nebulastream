# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def f(s):
    c = None
    b = c is None
    if b:
        c = {"ab": "x"}
    return c.get(s, "?")
