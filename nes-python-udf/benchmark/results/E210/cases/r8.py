# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(s):
    n = 0
    if isinstance(s, str):
        if not s:
            return "empty"
        s = s.split(",")
        n = 1
    else:
        n = 2
    return str(len(s)) + str(n)
def f(s):
    return g(s) + "|" + g([1, 2, 3])
