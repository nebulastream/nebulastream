# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def g(x: bytes | bytearray) -> bytes | bytearray:
    return x
def f(s):
    return g(s.encode()).decode()
