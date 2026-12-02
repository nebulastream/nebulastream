# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["+-5"], ["-+5"], ["+5"], ["-5"], ["++5"], ["--5"], ["+"], ["-"], [""], [" +7 "], ["\t-7\n"], ["+ 5"], ["+-5_0"], ["5_0"], ["12a"], ["0012"], ["9223372036854775807"], ["1e5"], ["+-1.5"], ["+1.5"], [" 1.5"], ["1e999"], ["-1e999"], ["+-٥"], ["٥"], ["+inf"], ["+-inf"]]
# int() and float() of a str: signs and whitespace. Codon took "+-5" as -5 until 2026-12-02; CPython raises ValueError.


def udf(s):
    try:
        i = str(int(s))
    except ValueError:
        i = "error"
    try:
        f = str(float(s))
    except ValueError:
        f = "error"
    return i + " " + f
