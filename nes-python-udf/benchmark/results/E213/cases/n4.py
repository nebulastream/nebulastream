# The body rebinds the name: the uses after the rebinding keep the Optional.
def f(text):
    x = None
    if text:
        x = text
    if x:
        y = x + "?"
        x = None
        return y + str(x)
    return "no"
