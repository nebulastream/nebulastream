# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
def f(s):
    l = [(s, s), ("a", "b")]
    return str(len(dict(l)))
