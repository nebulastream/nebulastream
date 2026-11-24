# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a/b;c"], ["a/b"], ["x;y"], [""]]
def split_first(url, allow_none=False):
    if "/" in url:
        i = url.find(";", url.rfind("/"))
        if i < 0:
            return url, None if allow_none else ""
    else:
        i = url.find(";")
    return url[:i], url[i + 1:]


def split_last(url):
    i = url.find(";")
    if i >= 0:
        return url[:i], url[i + 1:]
    return url, None


def udf(s):
    a, b = split_first(s, allow_none=True)
    c, d = split_first(s)
    e, f = split_last(s)
    return " ".join([a, str(b), c, str(d), e, str(f)])
