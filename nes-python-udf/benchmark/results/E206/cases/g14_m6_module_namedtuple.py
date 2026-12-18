# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
from collections import namedtuple
_T = namedtuple("_T", "a b")
def f(s):
    d = {"a": "b"}
    return s + str(len(d))
