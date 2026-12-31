# The same with an in-place update.
def f(text):
    x = 0
    for c in text:
        if c == "a":
            x += 0.5
        else:
            x += 1
    return str(x)
