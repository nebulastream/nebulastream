# `if a and b:` rules None out for both names.
def f(text):
    a = None
    b = None
    if len(text) > 1:
        a = text[0]
    if len(text) > 2:
        b = text[1]
    if a and b:
        return a + b
    return "-"
