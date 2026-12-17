# codon-fuzz: entry=udf args=INT64,FLOAT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 200
# codon-fuzz-split: 1
# codon-fuzz-inputs: [[0, 0.0, ""], [7, 3.14159, "a"], [-42, -2.5, "héllo"], [1234567, 1234.5678, "日本"], [-9876543210, 1e-7, "x y"], [5, 0.125, "%s"]]
# E205: format specs (str.format and f-strings; Codon has no builtin format()) and printf formats, each field a separate result.

SPECS_INT = ["", "05", "5", "<6", ">6", "^7", "*^9", "★>6", "é<5", "+", "-", " ", "#x", "#o", "#b", "x", "X", "08x",
             ",", "_", "010,", "+08", "=8"]
SPECS_FLOAT = ["", ".2f", "10.3f", "<12.1f", "★^12.2f", ",.2f", "_.1f", "%", ".1%", "e", ".3e", "g", "+.2f", "08.2f", "z.1f"]
SPECS_STR = ["", "5", "<5", ">5", "^5", "★^7", ".2", "z", "10.3"]
PRINTF = ["%d", "%05d", "%-6d|", "%+d", "% d", "%x", "%#x", "%o", "%5.2f", "%-8.3f|", "%e", "%s", "%10s|", "%-10s|",
          "%.2s", "%%", "a%db", "%r", "%c", "%5", "%y", "%(k)s"]


def field(text, value, spec):
    try:
        return ("{:" + spec + "}").format(value)
    except (ValueError, NotImplementedError, TypeError) as error:
        return "!E" + type(error).__name__


def printf(fmt, value):
    try:
        return fmt % value
    except (ValueError, NotImplementedError, TypeError, KeyError) as error:
        return "!E" + type(error).__name__


def udf(n, x, s):
    out = []
    for spec in SPECS_INT:
        out.append(field("i", n, spec))
    for spec in SPECS_FLOAT:
        out.append(field("f", x, spec))
    for spec in SPECS_STR:
        out.append(field("s", s, spec))
    out.append("{:02}:{:02}".format(n % 100, abs(n) % 60))
    out.append(f"{n:>8}|{x:.2f}|{s:^6}")
    for fmt in PRINTF:
        if fmt in ("%5.2f", "%-8.3f|", "%e"):
            out.append(printf(fmt, x))
        elif fmt in ("%s", "%10s|", "%-10s|", "%.2s", "%r"):
            out.append(printf(fmt, s))
        elif fmt == "%c":
            out.append(printf(fmt, (abs(n) % 90) + 33))
        elif fmt == "%%":
            out.append(printf(fmt, ()))
        elif fmt == "%(k)s":
            out.append(printf(fmt, {"k": s}))
        else:
            out.append(printf(fmt, n))
    out.append(printf("%s=%05d (%.1f)", (s, n, x)))
    return "\x1f".join(out)
