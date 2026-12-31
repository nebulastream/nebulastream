# A branch-local rebinding of a parameter, not used after the if.
def f(text):
    n = 0
    if "," in text:
        text = text.split(",")
        n = len(text)
    return str(n)
