# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["pfizer"], ["coronavac dose"], ["other"], [""], ["sim"]]
CODES = {"sim": 1, "nao": 2}


def rename(col):
    if col.find("pfizer") >= 0:
        return 3
    elif col.find("coronavac") >= 0:
        return 2
    else:
        return col


def lookup(col):
    try:
        return CODES[col]
    except KeyError:
        return col


def depth(n):
    if n <= 0:
        return 0
    return depth(n - 1) + 1


def udf(s):
    r = rename(s)
    kind = "int" if isinstance(r, int) else "str"
    return " ".join([str(r), kind, str(lookup(s)), str(depth(len(s)))])
