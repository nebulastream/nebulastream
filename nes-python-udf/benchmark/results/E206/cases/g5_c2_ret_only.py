# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string) -> bytes | bytearray:
    return string.encode("utf-8")
def f(s):
    return _impl(s).decode()
