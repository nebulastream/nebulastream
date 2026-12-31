# Three types: int, str, float.
def f(text):
    x = 0
    for c in text:
        if c == "a":
            x = "s"
        elif c == "b":
            x = 1.5
    return str(x)
