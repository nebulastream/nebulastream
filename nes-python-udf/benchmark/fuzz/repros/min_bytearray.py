# codon-fuzz: entry=f args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[{"b64": "aGVsbG8="}], [{"b64": ""}], [{"b64": "w6TDtsO8IQ=="}]]
# bytearray: from bytes, a size, a list of ints and a str; len, indexing, slicing, item assignment, append, extend, +=,
# iteration, ==, decode, hex, bytes(bytearray) as a copy.
def f(data):
    b = bytearray(data)
    parts = [str(len(b)), str(list(b))]
    copy = bytes(b)
    if len(b) > 0:
        b[0] = 65
        parts.append(str(b[0]) + " " + str(b[-1]))
        parts.append(str(list(b[1:3])))
    b.append(33)
    b.extend(b"xy")
    b.extend([1, 2])
    b += bytearray(b"!")
    parts.append(str(len(b)) + " " + b.hex())
    parts.append(str(copy == data) + " " + str(b == bytearray(data)))
    parts.append(str(list(bytearray(3))) + " " + str(list(bytearray([7, 8]))) + " " + bytearray("é", "utf-8").hex())
    parts.append(bytearray(data).decode())
    try:
        b[0] = 300
    except ValueError:
        parts.append("ValueError")
    return " | ".join(parts)
