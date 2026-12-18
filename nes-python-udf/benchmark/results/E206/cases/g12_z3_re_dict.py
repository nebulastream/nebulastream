# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
import re
def f(s):
    d = {"a": "b"}
    return re.sub("a", "b", s) + str(len(d))
