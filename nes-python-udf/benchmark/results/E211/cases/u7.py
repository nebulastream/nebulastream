# A loop variable that one path rebinds to an int.
def f(text):
    out = ""
    for w in text.split(","):
        if w == "b":
            w = len(w) + 10
        out += str(w)
    return out
