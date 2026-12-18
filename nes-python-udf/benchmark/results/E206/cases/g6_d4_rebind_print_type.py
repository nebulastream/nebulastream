# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str):
    string = b"xy"
    return len(string)
def f(s):
    return str(_impl(s))
