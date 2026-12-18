# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str):
    if isinstance(string, str):
        string = string.encode("utf-8")
    return len(string)
def f(s):
    return str(_impl(s))
