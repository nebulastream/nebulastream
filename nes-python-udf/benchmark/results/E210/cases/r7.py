# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(s):
    if isinstance(s, int):
        return "int"
    if isinstance(s, str):
        s = s.encode()
    return str(len(s)) + str(s[0] if s else 0)
def f(s):
    return g(s) + "|" + g(5) + "|" + g(b"xy")
