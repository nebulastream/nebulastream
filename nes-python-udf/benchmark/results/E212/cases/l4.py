# A while loop whose condition reads the rebound name.
def f(text):
    s = text
    while len(s) > 1:
        s = s[1:]
        if s.startswith("b"):
            s = s.upper()
    return s
