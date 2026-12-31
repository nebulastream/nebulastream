# A union value used with an operator after the loop.
def f(text):
    total = 0
    for c in text:
        if c == "a":
            total = total * 1.5
        total = total + 1
    return str(total * 2)
