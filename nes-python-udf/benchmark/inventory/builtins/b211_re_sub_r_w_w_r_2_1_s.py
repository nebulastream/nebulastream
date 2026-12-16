# codon-fuzz: entry=udf args=VARSIZED,VARSIZED,INT64,FLOAT64 returns=VARSIZED
# expression: re.sub(r'(\w)(\w*)', r'\2\1', s)
import re


def udf(s, t, n, x):
    return re.sub(r'(\w)(\w*)', r'\2\1', s)
