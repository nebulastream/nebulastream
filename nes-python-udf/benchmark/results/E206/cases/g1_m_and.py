# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def f(s):
    c = None
    if c is None and len(s) > 0:
        c = {"ab": "x"}
    if c is None:
        return "none"
    return c.get(s, "?")
