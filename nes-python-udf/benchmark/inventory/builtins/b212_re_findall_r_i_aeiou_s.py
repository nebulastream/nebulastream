# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: re.findall(r'(?i)[aeiou]', s)
import re


def udf(s, t, n, x):
    return "\x1e".join(re.findall(r'(?i)[aeiou]', s))
