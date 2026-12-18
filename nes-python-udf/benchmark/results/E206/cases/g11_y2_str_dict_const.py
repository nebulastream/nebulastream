# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
from urllib.parse import parse_qsl
def f(s):
    d = {"a": "b"}
    return str(len(parse_qsl(s))) + str(len(d))
