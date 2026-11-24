# codon-fuzz: entry=udf args=INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [[0], [1], [2], [3], [-1]]
class AddressError(ValueError):
    pass


class MaskError(ValueError):
    pass


def check(n):
    if n == 1:
        raise AddressError("address " + str(n))
    if n == 2:
        raise MaskError("mask " + str(n))
    if n == 3:
        raise KeyError("k" + str(n))
    if n < 0:
        raise ValueError("negative")
    return n


def udf(n):
    parts = []
    try:
        check(n)
        parts.append("none")
    except (AddressError, MaskError) as error:
        parts.append("own " + str(error))
    except (KeyError, IndexError):
        parts.append("lookup")
    except ValueError as error:
        parts.append("value " + str(error))
    try:
        check(n)
    except (MaskError,):
        parts.append("mask only")
    except (ValueError, KeyError):
        parts.append("any")
    return " ".join(parts)
