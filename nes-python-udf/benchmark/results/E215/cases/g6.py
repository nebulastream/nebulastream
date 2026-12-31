# An Optional[str] variable that becomes an int in a nested if, tested with `is not None` and shown with !r (CPython's
# urllib.parse ParseResult.port).
def port_of(p):
    port = p
    if port is not None:
        if port.isdigit() and port.isascii():
            port = int(port)
        else:
            return f"bad {port!r}"
        if not (0 <= port <= 65535):
            return "range"
    return port


def f(text):
    head = text.split(",")[0].split("=")[-1]
    p = head if head[:1] != "x" else None
    return repr(port_of(p)) + "|" + repr(port_of("8080")) + "|" + repr(port_of("99999"))
