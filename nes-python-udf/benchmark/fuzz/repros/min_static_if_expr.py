# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a"], [""], ["xyz"]]
# If expressions whose condition is static (a test of a value that is always None), with literals as branches.


def mark(x=None):
    return "!" if x is None else "?"


def count(x=None):
    return 1 if x is None else 2


def udf(s):
    x = None
    y = "none" if x is None else "some"
    n = (3 if x is not None else 4) + count() + count(s)
    return s + ("!" if x is None else "?") + y + str(n) + mark() + mark(s) + ("t" if True else "f")
