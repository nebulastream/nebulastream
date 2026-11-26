# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7]]
# str len, indexing, slicing, find/index results, isascii and reversed iteration on long strings (more than one 256-byte
# block of the unicode plugin's offset search) with 2-, 3- and 4-byte characters at and around the block boundaries.
PIECES = ["a", "b", "é", "ß", "€", "中", "😀", " ", "z"]


def build(seed):
    out = []
    state = seed * 7 + 3
    for _ in range(700 + seed * 37):
        state = (state * 1103515245 + 12345) % 2147483648
        out.append(PIECES[state % len(PIECES)] if state % 5 else "x")
    return "".join(out)


def f(seed):
    s = build(seed)
    n = len(s)
    parts = [str(n), str(s.isascii()), str(("x" * n).isascii())]
    for i in (0, 1, 63, 64, 85, 86, 127, 128, 255, 256, 257, n // 2, n - 2, n - 1, -1, -n):
        parts.append(s[i])
    for a, b in ((0, 300), (250, 270), (n - 300, n), (100, 100), (5, n - 5)):
        parts.append(str(len(s[a:b])) + s[a:b][:3] + s[a:b][-3:])
    parts.append(s[::97])
    parts.append(str(s.find("😀")) + " " + str(s.rfind("中")) + " " + str(s.find("€", 300)) + " " + str(s.count("é")))
    parts.append("".join(reversed(s[:40])))
    try:
        parts.append(s[n])
    except IndexError as e:
        parts.append("IndexError " + str(e))
    return "|".join(parts)
