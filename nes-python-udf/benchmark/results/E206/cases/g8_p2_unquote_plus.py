# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["a=b"]]
from urllib.parse import unquote_plus
def f(s):
    return unquote_plus(s)
