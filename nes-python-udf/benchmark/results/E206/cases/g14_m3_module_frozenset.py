# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
_m = frozenset("abc")
def f(s):
    d = {"a": "b"}
    return s + str(len(d))
