# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
_c = None
def g(s):
    global _c
    if _c is None:
        _c = {b"a": b"b"}
    return _c.get(s.encode(), b"")
def f(s):
    d = {"a": "b"}
    return str(len(g(s))) + str(len(d))
