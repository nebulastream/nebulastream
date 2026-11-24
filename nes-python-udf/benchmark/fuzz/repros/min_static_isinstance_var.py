# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["abc"], [""], ["%41"]]
def _coerce(*args):
    str_input = isinstance(args[0], str)
    for arg in args[1:]:
        if arg and isinstance(arg, str) != str_input:
            raise TypeError("Cannot mix str and non-str arguments")
    if str_input:
        return args + ("str",)
    return tuple(x.decode() for x in args) + ("bytes",)


def _kind(x):
    has_upper = hasattr(x, "upper")
    if not has_upper:
        return str(x + 1)
    return x.upper()


def udf(s):
    a = _coerce(s, "x")
    b = _coerce(s.encode(), b"y")
    flag = isinstance(s, str)
    flag = False
    return " ".join([a[0], a[2], b[0], b[2], _kind(s), _kind(3), str(flag)])
