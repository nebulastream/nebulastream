# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["http://a.b/c?q=1"], ["https://x.y/z"]]
from urllib.parse import urlparse
def f(s):
    d = {"a": "b"}
    return urlparse(s).netloc + str(len(d))
