# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["12"], ["x"], [""]]
class ParseError(ValueError):
    pass


def parse(s):
    try:
        return int(s)
    except ValueError as exc:
        raise ParseError("bad number " + repr(s)) from None


def parse_chained(s):
    try:
        return int(s)
    except ValueError as exc:
        raise ParseError("bad number " + repr(s)) from exc


def udf(s):
    parts = []
    for f in (parse, parse_chained):
        try:
            parts.append(str(f(s)))
        except ParseError as error:
            parts.append(str(error) + " " + str(error.__cause__ is None))
    return " | ".join(parts)
