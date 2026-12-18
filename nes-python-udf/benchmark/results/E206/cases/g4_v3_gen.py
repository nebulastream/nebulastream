# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | bytearray | str) -> bytes | bytearray:
    if isinstance(string, str):
        string = string.encode("utf-8")
    return string
def gen(s):
    yield _impl(s).decode()
def f(s):
    return "".join(gen(s))
