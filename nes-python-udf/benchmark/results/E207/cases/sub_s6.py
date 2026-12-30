# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(dict):
    def __init__(self, safe):
        self.safe = safe
def f(s):
    d = dict()
    d["a"] = "b"
    return str(len(d))
