# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str):
    return string
def f(s):
    x = _impl(s)
    if isinstance(x, str):
        return x
    return "?"
