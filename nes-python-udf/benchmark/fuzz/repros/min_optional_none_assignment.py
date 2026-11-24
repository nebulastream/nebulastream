# codon-fuzz: entry=udf args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs: [["a:1"], ["[b]"], [""], ["[c]:8"], ["d"]]
def hostinfo(netloc):
    _, have_open_br, bracketed = netloc.partition("[")
    if have_open_br:
        hostname, _, port = bracketed.partition("]")
        _, _, port = port.partition(":")
    else:
        hostname, _, port = netloc.partition(":")
    if not port:
        port = None
    return hostname, port


def first_word(s):
    word = s.split(" ")[0]
    if word == "":
        word = None
    return word


def udf(s):
    host, port = hostinfo(s)
    word = first_word(s)
    return " ".join([host, str(port), str(port is None), str(word), str(word is None)])
