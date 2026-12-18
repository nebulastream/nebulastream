# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["a=b"]]
from urllib.parse import unquote
def f(s):
    return unquote(s)
