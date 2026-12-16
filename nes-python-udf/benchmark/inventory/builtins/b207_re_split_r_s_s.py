# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: re.split(r'[,;]\s*', s)
import re


def udf(s, t, n, x):
    return "\x1e".join(re.split(r'[,;]\s*', s))
