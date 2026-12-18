# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
from urllib.parse import parse_qsl
def f(s):
    l = parse_qsl(s)
    return l.__class__.__name__ + "|" + l[0].__class__.__name__
