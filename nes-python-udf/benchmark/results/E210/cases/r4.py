# codon-fuzz: entry=f args=VARSIZED returns=VARSIZED
# codon-fuzz-inputs: [["abc"], ["x,y,z"], [""], ["a"]]
# codon-fuzz-rows: 0
def g(s, safe="/"):
    if isinstance(safe, str):
        safe = safe.encode("ascii", "ignore")
    else:
        safe = bytes([c for c in safe if c < 128])
    return str(len(safe)) + s + str(safe[0] if safe else -1)
def f(s):
    return g(s) + "|" + g(s, b"ab") + "|" + g(s, "")
