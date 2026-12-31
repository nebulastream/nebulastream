# A loop-carried variable keeps its value across iterations (no new variable; E211 union).
def f(text):
    x = 0
    seen = []
    for c in text:
        seen.append(str(x))
        if c == "a":
            x = "s"
    return ",".join(seen)
