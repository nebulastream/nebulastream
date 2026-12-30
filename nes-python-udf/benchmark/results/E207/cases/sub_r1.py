# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(dict):
    def __init__(self, safe):
        self.safe = safe
    def put(self, b):
        self[b] = chr(b)
def f(s):
    d = {"a": "b"}
    return str(len(d))
