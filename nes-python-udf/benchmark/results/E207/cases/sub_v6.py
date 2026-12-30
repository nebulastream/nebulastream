# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(list):
    def __init__(self, n):
        super().__init__()
        self.n = n
def f(s):
    q = Q(2)
    q.append(5)
    d = ["a"]
    return str(len(d)) + str(len(q)) + str(q.n)
