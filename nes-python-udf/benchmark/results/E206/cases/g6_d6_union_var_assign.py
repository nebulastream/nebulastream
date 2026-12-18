# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def f(s):
    x: bytes | bytearray | str = s
    x = s.encode()
    y: bytes | bytearray = x
    return str(len(y))
