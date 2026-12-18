# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
from urllib.parse import parse_qsl
def f(s):
    k = parse_qsl(s)[0][0]
    return str(len(k)) + ":" + str(hash(k) != 0)
