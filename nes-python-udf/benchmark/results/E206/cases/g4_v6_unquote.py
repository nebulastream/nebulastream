# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
from urllib.parse import unquote
def f(s):
    return unquote(s)
