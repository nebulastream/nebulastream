# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
import re
def _impl(string: bytes | bytearray | str) -> bytes | bytearray:
    if isinstance(string, str):
        string = string.encode("utf-8")
    return string
def gen(s):
    for m in re.finditer("([a-z]+)", s):
        yield _impl(m[1]).decode()
def f(s):
    return "".join(gen(s))
