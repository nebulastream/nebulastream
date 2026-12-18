# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str) -> bytes | bytearray:
    if isinstance(string, str):
        string = string.encode("utf-8")
    return string
def f(s):
    return str(len(_impl(s)))
