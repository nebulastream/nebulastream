# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: re.escape(s)
import re


def udf(s, t, n, x):
    return re.escape(s)
