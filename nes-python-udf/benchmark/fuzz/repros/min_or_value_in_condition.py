# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["http"], [""], ["ftp"], ["x"]]
USES = ["", "ftp", "http"]


def udf(s):
    parts = []
    if (s or "none") == "none":
        parts.append("empty")
    if (s or "") in USES and len(s or "x") > 0:
        parts.append("uses")
    if not (s and s.upper()) == "FTP":
        parts.append("not-ftp")
    while (s or "") != "" and len(parts) < 5:
        parts.append("loop")
        s = s[1:]
    parts.append("x" if (s and "a") == "a" else "y")
    return " ".join(parts)
