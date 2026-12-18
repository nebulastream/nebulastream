# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["q=running+shoes&page=2"], ["x=1"]]
def f(s):
    k = s.split("=")[0]
    return str(len({k: 1}))
