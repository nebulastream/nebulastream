# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(q):
    if hasattr(q, "items"):
        q = q.items()
    return ",".join(k + "=" + v for k, v in q)
def f(s):
    return g({"a": s, "b": "2"}) + "|" + g([("c", s)])
