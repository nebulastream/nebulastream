# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(text):
    out = []
    if isinstance(text, str):
        text = text.split(",")
    for c in text:
        out.append(c.upper())
    return "-".join(out) + str(len(text))
def f(s):
    return g(s) + "|" + g(["p", "q"])
