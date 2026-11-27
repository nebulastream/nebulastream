# codon-fuzz: entry=f args=INT64 returns=VARSIZED
# codon-fuzz-rows: 400
# codon-fuzz-inputs: [[0], [1], [2], [3], [4], [5], [6], [7]]
# numpy float32 and float16 scalars with a Python float, both orders, as NumPy 2 (NEP 50: the float becomes float32 or
# float16 first): arithmetic, comparisons, pow, divmod; values that differ between float32 and float64 (0.1, 1/3,
# 2**24 + 1), infinity and NaN. %, // and divmod with floor semantics, also by zero (NumPy: no error). int() of a float32 or float16 NaN or infinity raises as int() of a float.
import numpy as np


def next_value(state):
    """A 31-bit LCG: products stay below 2**62, so Codon's int64 and CPython agree."""
    state[0] = (state[0] * 1103515245 + 12345) % 2147483648
    return state[0] >> 4


FLOATS = [0.1, 1.0 / 3.0, 16777217.0, 0.25, -2.5, 1e-8, 3.0, 1e40, float("inf"), float("nan"), 0.5, 7.0]


def show(x) -> str:
    return repr(float(x))


def ops32(a: np.float32, b: float) -> str:
    out = [show(a + b), show(b + a), show(a - b), show(b - a), show(a * b), show(b * a)]
    if b != 0.0 and a != np.float32(0.0):
        out += [show(a / b), show(b / a)]
    out += [str(a == b), str(b == a), str(a != b), str(a < b), str(b < a), str(a > b), str(b > a), str(a <= b),
            str(b <= a), str(a >= b), str(b >= a)]
    return " ".join(out)


def ops16(a: np.float16, b: float) -> str:
    out = [show(a + b), show(b + a), show(a - b), show(b - a), show(a * b), show(b * a)]
    out += [str(a == b), str(b == a), str(a < b), str(b < a), str(a > b), str(b > a), str(a <= b), str(b >= a)]
    return " ".join(out)


def checked_int(x) -> str:
    try:
        return str(int(x))
    except ValueError as error:
        return "ValueError " + str(error)
    except OverflowError as error:
        return "OverflowError " + str(error)


def f(seed):
    state = [abs(seed) % 2147483648]
    next_value(state)
    b = FLOATS[next_value(state) % len(FLOATS)]
    c = FLOATS[next_value(state) % len(FLOATS)]
    if c - c != 0.0:  # float32 from inf or nan: fine, but keep finite values more frequent
        c = float(next_value(state) % 1000) / 7.0
    a = np.float32(c)
    h = np.float16(float(next_value(state) % 200) / 8.0)
    out = ["f32 " + ops32(a, b), "f16 " + ops16(h, b)]
    small = float(next_value(state) % 5) / 2.0
    out.append("pow " + show(np.float32(1.5) ** small) + " " + show(small ** np.float32(1.5)))
    if b == b and b - b == 0.0 and b != 0.0:
        q, r = divmod(a, b)
        out.append("divmod " + show(q) + " " + show(r) + " " + show(a // b) + " " + show(a % b))
    zero = np.float32(0.0)
    out.append("zero " + show(a // zero) + " " + show(a % zero) + " " + show(np.float16(h) % np.float16(0.0)))
    hb = np.float16(float(next_value(state) % 40) / 4.0 - 5.0)
    if hb != np.float16(0.0):
        q16, r16 = divmod(h, hb)
        out.append("f16 divmod " + show(q16) + " " + show(r16) + " " + show(h // hb) + " " + show(h % hb))
    out.append("int " + checked_int(np.float32(b)) + " | " + checked_int(np.float16(b)) + " | " + checked_int(a))
    return "\n".join(out)
