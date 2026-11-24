# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["12a"], ["x"], ["b7"], [""]]
import re

LOOKUPS = [
    ("x", "ex"),
    ("12", None),
    ("b", "bee"),
]


def label(s: str) -> str:
    return "<" + s + ">"


def find(s):
    for key, value in LOOKUPS:
        if key in s:
            return value
    return None


def udf(s):
    parts = []
    m = re.match(r"^(\d+)", s)
    result = {"number": "", "flat": ""}
    if m:
        number = m.group(1)
        result["number"] = number
        parts.append(label(number))
        parts.append(label(m[1]))
    parts.append(result["number"] + "/" + result["flat"])
    parts.append(str(find(s)))
    pairs = [("a", None), ("b", s)]
    parts.append(str(len([p for p in pairs if p[1] is None])))
    return " | ".join(parts)
