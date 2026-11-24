# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["F9 B9 L9 R9"], ["F18 B9 L12 R6"], ["F1 B2"], ["F7"]]


def mean(value: str) -> int:
    try:
        values = [int(side[1:]) for side in value.split()]
        return sum(values) / len(values)
    except ValueError:
        raise ValueError(f"Unrecognized format: {value}")


def count(value: str) -> int:
    return len(value.split())


def depth(n: int) -> int:
    if n <= 0:
        return 0
    return depth(n - 1) + 1


def udf(s):
    m = mean(s)
    return " ".join([str(m), type(m).__name__, str(count(s) * 2), str(depth(len(s)))])
