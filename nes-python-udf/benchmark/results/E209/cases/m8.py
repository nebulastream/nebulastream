# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""], ["a&b=c d"]]
# codon-fuzz-rows: 0
from urllib.parse import urlencode
def f(s):
    return urlencode({"q": s, "n": "1"})
