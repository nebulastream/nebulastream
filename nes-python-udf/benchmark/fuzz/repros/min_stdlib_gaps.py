# codon-fuzz: entry=udf args=VARSIZED,INT64 returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["new york", 5], ["  salt   lake city ", 1234], ["x", 0], ["", 99]]
import math
import string
import sys
from typing import Any, AnyStr


def first_word(s: str) -> str | None:
    words = s.split()
    return words[0] if words else None


def lower(value: AnyStr | None) -> AnyStr | None:
    if value is not None:
        return value.lower()
    return value


def describe(value: Any) -> str:
    return str(value)


def udf(s, n):
    parts = []
    parts.append("{} has {} chars".format(s, len(s)))
    parts.append("{0}-{1}-{0}".format(n, s))
    parts.append("{:02}:{:02}".format(n // 60, n % 60))
    parts.append("{name!r} {value:>8.2f} {{literal}}".format(name=s, value=n / 7))
    parts.append("[{:^10}]".format(s))
    parts.append(string.capwords(s))
    parts.append(string.capwords(s, " "))
    parts.append(str(math.isqrt(n * n + n)))
    parts.append(str(sys.version_info[0] == 3))
    parts.append(str(first_word(s)))
    parts.append(str(lower(s.upper())))
    parts.append(describe(n))
    try:
        raise ValueError("Invalid data", "details " + s)
    except ValueError as e:
        parts.append(str(e))
    try:
        raise ValueError(n)
    except ValueError as e:
        parts.append(str(e))
    parts.append(formats(n))
    return " | ".join(parts)


def formats(x):
    return " ".join(["{:.1%}".format(x / 1000), "{:%}".format(0.25), "{:_.1f}".format(x * 1000.5), "{:_}".format(x * 100000),
                     "{:,}".format(x * 1000), "{:_>8}".format(x)])
