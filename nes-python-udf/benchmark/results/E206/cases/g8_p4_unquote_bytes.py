# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["a=b"]]
from urllib.parse import unquote_to_bytes
def f(s):
    return str(len(unquote_to_bytes(s)))
