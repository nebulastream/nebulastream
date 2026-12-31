# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(s):
    if len(s) > 0:
        if isinstance(s, str):
            s = s.split(",")
    return str(len(s))
def f(s):
    return g(s)
