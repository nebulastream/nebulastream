# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(dict):
    def __init__(self, items):
        super().__init__(items)
        self.n = 1
def f(s):
    q = Q({1: "a", 2: "b"})
    return str(len(q)) + q[2] + str(q.n)
