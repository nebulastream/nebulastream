# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["a%20b"], ["cd"]]
def _impl(string: bytes | str | None) -> int:
    return 0 if string is None else len(string)
def f(s):
    x = None if len(s) > 10 else s
    return str(_impl(x))
