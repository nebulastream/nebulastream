# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["abc"], ["a-b_c.d~"], [""], ["x\\y"], ["%41"]]
SAFE = frozenset(b"ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                 b"abcdefghijklmnopqrstuvwxyz"
                 rb"0123456789"
                 b"_.-~")
SAFE_BYTES = bytes(SAFE)


def udf(s):
    data = s.encode()
    parts = [type(b"").__name__, str(len(b"\x00\xff")), str(b"AB"[0]), str(list(b"\x01\x7f"))]
    parts.append(str(sum(1 for c in data if c in SAFE)))
    parts.append(repr(b"q'" + data))
    parts.append(repr(rb"\x41\n"))
    parts.append(repr(B"Z"))
    parts.append(str(data == s.encode() and data.startswith(b"a")))
    parts.append(str(b"%" in data))
    parts.append(str(len(SAFE_BYTES)) + " " + str(sorted(SAFE_BYTES)[0]))
    parts.append(repr(data.rstrip(b"~.") + bytes([65, 66])))
    return " ".join(parts)
