# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
from urllib.parse import unquote
def f(s):
    k = unquote(s)
    return str(hash(k) != 0)
