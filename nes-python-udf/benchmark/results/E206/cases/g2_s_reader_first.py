# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["ab"], ["cd"]]
_c = None
def get():
    return _c
def init():
    global _c
    if _c is None:
        _c = {"ab": "x"}
def f(s):
    if get() is None:
        init()
    return _c.get(s, "?")
