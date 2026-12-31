# A union value as an argument of a function that is generic.
def g(v):
    return str(v) + "!"

def f(text):
    x = 0
    for c in text:
        if c == "b":
            x = c
    return g(x)
