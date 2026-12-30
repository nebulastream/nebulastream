# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
def g(s, a=None, b=None):
    if isinstance(s, str):
        if not s:
            return s
        if a is None:
            a = 'utf-8'
        if b is None:
            b = 'strict'
        return s.encode(a, b).decode(a) + a + b
    return "?"
def f(s):
    return g(s) + "|" + g(s, "ascii") + "|" + g(s, b="ignore")
