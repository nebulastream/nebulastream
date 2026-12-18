# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str) -> bytes:
    if isinstance(string, str):
        return string.encode("utf-8")
    return b""
def f(s):
    return _impl(s).decode()
