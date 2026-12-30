# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""], ["a&b=c d"], ["ümlaut/€"]]
# codon-fuzz-rows: 0
from urllib.parse import quote, quote_plus
def f(s):
    return quote(s) + "|" + quote(s, safe="") + "|" + quote_plus(s)
