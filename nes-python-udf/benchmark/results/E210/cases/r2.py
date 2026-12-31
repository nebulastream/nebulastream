# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def f(s):
    x = s
    if len(s) > 2:
        x = len(s)
    else:
        x = 0
    return str(x * 2)
