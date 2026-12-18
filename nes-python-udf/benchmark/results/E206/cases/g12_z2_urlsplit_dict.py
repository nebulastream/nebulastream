# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
from urllib.parse import urlsplit
def f(s):
    d = {"a": "b"}
    return urlsplit(s).path + str(len(d))
