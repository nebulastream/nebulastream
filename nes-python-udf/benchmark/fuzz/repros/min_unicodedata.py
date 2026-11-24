# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["abc"], [""], ["Café Ünïcödé"], ["ﬁ ½ ² Ⅻ ｆｕｌｌ"], ["한국어 가"], ["ẹ́ ạ́"], ["Straße ǅ Å Å"], ["ℌ𝔢𝔩𝔩𝔬 ㌀ ﷺ"], ["x͸y"], ["a\u1acf\u0323 e\u0323\u1acf\u0301 o\u0301"]]
import unicodedata


def udf(s):
    parts = []
    for form in ("NFC", "NFD", "NFKC", "NFKD"):
        n = unicodedata.normalize(form, s)
        parts.append(form + ":" + str(len(n)) + ":" + n + ":" + str(unicodedata.is_normalized(form, s)))
    parts.append("".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c)))
    parts.append(",".join(unicodedata.category(c) for c in s[:12]))
    parts.append(",".join(str(unicodedata.combining(c)) for c in unicodedata.normalize("NFD", s)[:12]))
    parts.append(str(unicodedata.decimal("٣", -1)) + str(unicodedata.decimal("x", -1)))
    try:
        unicodedata.normalize("NFX", s)
    except ValueError as error:
        parts.append("ValueError " + str(error))
    try:
        unicodedata.category("ab")
    except TypeError as error:
        parts.append("TypeError " + str(error))
    return " | ".join(parts)
