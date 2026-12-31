# `if not x: return` rules None out after the if.
def f(text):
    x = None
    if text:
        x = text.upper()
    if not x:
        return "empty"
    return x + "!"
