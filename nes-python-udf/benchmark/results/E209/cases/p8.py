# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
def g(s, a=None):
    if len(s) > 2:
        if a is None:
            a = 'x'
    return s + str(a)
def f(s):
    return g(s)
