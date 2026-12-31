# A loop-carried variable: int, then float on some iterations.
def f(text):
    x = 0
    for c in text:
        if c == "a":
            x = x + 0.5
        else:
            x = x + 1
    return str(x) + " " + str(isinstance(x, float))
