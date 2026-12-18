# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
import re
_p = re.compile("a")
def f(s):
    d = {"a": "b"}
    return s + str(len(d))
