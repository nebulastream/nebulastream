# `if version:` rules None out (tlhop_parser_cpe).
def f(text):
    version = None
    if ":" in text:
        version = text.split(":")[1]
    if version:
        return ":".join([version, "x"])
    return "none"
