# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=BOOLEAN
# expression: bool(re.match(r'^[A-Z][a-z]+$', s))
import re


def udf(s, t, n, x):
    return bool(re.match(r'^[A-Z][a-z]+$', s))
