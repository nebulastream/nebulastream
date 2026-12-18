# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["https://www.example.com/search?q=running+shoes&page=2&sort=price_asc"], ["http://a/b?x=1"]]
import json
def f(s):
    return json.dumps(dict([("q", s), ("p", "2")]))
