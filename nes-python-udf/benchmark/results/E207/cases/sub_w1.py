# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["xyz"]]
# codon-fuzz-rows: 0
class Q(dict):
    pass
def f(s):
    q = Q()
    q[1] = "x"
    return str(len(q)) + q[1]
