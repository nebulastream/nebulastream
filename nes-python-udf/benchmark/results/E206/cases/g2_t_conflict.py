# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
def a():
    global _c
    _c = 1
def b():
    global _c
    _c = "s"
def f(s):
    a()
    b()
    return s
