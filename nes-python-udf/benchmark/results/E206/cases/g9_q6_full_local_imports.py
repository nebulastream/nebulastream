# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["https://www.example.com/search?q=running+shoes&page=2&sort=price_asc"], ["http://a/b?x=1"]]
def f(s):
    from urllib.parse import urlparse, parse_qsl
    import json
    return json.dumps(dict(parse_qsl(urlparse(s)[4])))
