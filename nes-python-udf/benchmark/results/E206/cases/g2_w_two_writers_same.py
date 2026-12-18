# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
def a():
    global _c
    _c = 1
def b():
    global _c
    _c = 2
def f(s):
    if len(s) > 5:
        a()
    else:
        b()
    return str(_c)
