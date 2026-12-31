# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def f(s):
    x = s
    if len(s) > 1:
        x = s + s
    h = lambda: x
    return h()
