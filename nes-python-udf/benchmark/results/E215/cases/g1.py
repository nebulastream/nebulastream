# bytes.decode with the error handlers replace, ignore and backslashreplace; ASCII and Latin-1; strict errors.
def f(text):
    data = text.encode("utf-8")
    bad = data + b"\xff" + data[:1] + b"\xe2\x82" + b"\xc3"
    out = [bad.decode("utf-8", "replace"), bad.decode("utf-8", errors="ignore"),
           bad.decode("utf-8", "backslashreplace"), data.decode("ascii", "replace"),
           (data + b"\xe9").decode("latin-1"), bad.decode("UTF8", "replace")]
    for codec in ("utf-8", "ascii"):
        try:
            out.append(bad.decode(codec))
        except UnicodeDecodeError as e:
            out.append("UnicodeDecodeError " + str(e))
    try:
        bad.decode("utf-8", "nosuch")
    except LookupError as e:
        out.append("LookupError " + str(e))
    # Code points in hex: the runner output escapes backslashes.
    return " / ".join(",".join("%x" % ord(c) for c in s) for s in out)
