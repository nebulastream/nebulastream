# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def f(s):
    c = None
    if c is None or len(s) < 0:
        c = {"ab": "x"}
    return c.get(s, "?")
