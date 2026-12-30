# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
def g(s, a=None):
    if len(s) > 2:
        if a is None:
            a = 'long'
        s = s + a
    elif len(s) > 0:
        if a is None:
            a = 'short'
        s = a + s
    else:
        s = "empty"
    return s
def f(s):
    return g(s) + "|" + g(s, "A")
