# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x y/z?"], [""]]
# codon-fuzz-rows: 0
def f(s):
    d = {"a": "A"}
    try:
        return d[s]
    except KeyError:
        return "keyerror"
