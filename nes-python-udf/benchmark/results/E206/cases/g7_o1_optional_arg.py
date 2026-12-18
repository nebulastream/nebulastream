# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
from typing import Optional
def _impl(string: bytes | bytearray | str) -> int:
    return len(string)
def f(s):
    x: Optional[str] = s
    return str(_impl(x))
