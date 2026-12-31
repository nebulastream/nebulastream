# Escapes in string literals: \u and \U stayed backslash text, \xe9 and octal \351 gave one raw byte instead of U+00E9.
def f(text):
    s = "\u00e9|\ufffd|\x41|\U0001F600|\xe9|\351|" + text
    b = b"\xe9\u00e9"
    return ",".join("%x" % ord(c) for c in s) + " " + str(len(b))
