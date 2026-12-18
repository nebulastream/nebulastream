# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["a=b"]]
from urllib.parse import parse_qsl
def f(s):
    return str(len(parse_qsl(s.replace("+", ""))))
