# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
def g(s, a=None):
    if len(s) > 0:
        for c in s:
            if a is None:
                a = ''
            a = a + c
        return a
    return "-"
def f(s):
    return g(s)
