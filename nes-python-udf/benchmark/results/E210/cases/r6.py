# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def f(s):
    y = 0
    if s:
        y = len(s)
    else:
        y = -1
    z = y * 2
    if z > 4:
        y = z
    return str(y) + str(z)
