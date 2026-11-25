# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["58.5"], ["2.5"], ["-2.5"], ["0.125"], ["2.675"], ["1234.5678"], ["-0.4"], ["250.5"], ["123456789012.5"], ["5e-324"], ["0"]]
# Python's round: round(float) is an int with ties to even; round(float, n) is correctly rounded from the exact binary
# value; round(int, n) is an int. (round(1e22) needs an int above 64 bits: OverflowError in Codon, not tested here.)


def udf(s):
    x = float(s)
    parts = [str(round(x)), type(round(x)).__name__, str(round(x, 0)), str(round(x, 1)), str(round(x, 2)),
             str(round(x, 3)), str(round(x, -1)), str(round(x, -2)), str(round(x, -3)), str(round(x, 400)),
             str(round(x, -400))]
    i = int(x) if abs(x) < 1e18 else 7
    parts += [str(round(i)), str(round(i, 2)), str(round(i, -1)), str(round(i, -2)), str(round(i + 50, -2)),
              str(round(i + 150, -2)), str(round(-i - 25, -1)), str(round(True))]
    return "|".join(parts)
