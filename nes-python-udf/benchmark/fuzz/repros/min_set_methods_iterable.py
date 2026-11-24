# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["12af"], ["xyz"], [""], ["0123456789"]]
HEX = frozenset("0123456789abcdefABCDEF")


def udf(s):
    a = set("01234")
    parts = [str(HEX.issuperset(s)), str(a.issubset(s)), str(a.isdisjoint(s)),
             "".join(sorted(a.union(s))), "".join(sorted(a.intersection(s))), "".join(sorted(a.difference(s))),
             "".join(sorted(a.symmetric_difference(s))), str(a.issuperset({"1"})), str(a.issubset(HEX))]
    b = set(a)
    b.update(s)
    c = set(a)
    c.intersection_update(s)
    d = set(a)
    d.difference_update(s)
    e = set(a)
    e.symmetric_difference_update(s)
    parts += ["".join(sorted(x)) for x in (b, c, d, e)]
    return " ".join(parts)
