# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [255], [256], [3232235777], [-1], [-129], [9223372036854775807], [-9223372036854775808]]
def udf(n):
    parts = []
    parts.append(str(int.from_bytes(map(int, str((n & 0xFFFF) % 1000).zfill(3)), "big")))
    parts.append(str(int.from_bytes([1, 2, 3], "little")))
    parts.append(str(int.from_bytes([0xFF, 0x7F], "little", signed=True)))
    parts.append(str(int.from_bytes(n.to_bytes(8, "big", signed=True), "big", signed=True)))
    parts.append(str(int.from_bytes(n.to_bytes(8, "little", signed=True), "little", signed=True)))
    parts.append(".".join(map(str, (n & 0xFFFFFFFF).to_bytes(4, "big"))))
    parts.append(repr(n.to_bytes(9, "big", signed=True)))
    try:
        parts.append(repr(n.to_bytes(1)))
    except OverflowError as error:
        parts.append("OverflowError " + str(error))
    try:
        int.from_bytes([1, 256])
    except ValueError as error:
        parts.append("ValueError " + str(error))
    try:
        int.from_bytes([1], "middle")
    except ValueError as error:
        parts.append("ValueError " + str(error))
    return " ".join(parts)
