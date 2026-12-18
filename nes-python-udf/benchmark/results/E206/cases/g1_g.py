# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
def f(s):
    c = None
    if c is None:
        c = {"ab": "x"}
    d = c
    return d.get(s, "?")
