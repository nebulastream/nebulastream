# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(text):
    results = []
    if text:
        if isinstance(text, str):
            text = text.split(",")
        for c in text:
            results.append(c + "!")
    return ";".join(results)
def f(s):
    return g(s) + "|" + g(["k"])
