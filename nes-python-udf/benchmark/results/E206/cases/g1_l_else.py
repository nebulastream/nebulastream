# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def f(s):
    c = None
    if c is not None:
        pass
    else:
        c = {"ab": "x"}
    return c.get(s, "?")
