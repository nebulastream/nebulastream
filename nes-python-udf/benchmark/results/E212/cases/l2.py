# A loop variable that a branch rebinds by star unpacking and uses in the branch (tlhop_parser_cpe).
def f(text):
    res = []
    for cpe in text.split(","):
        part = ""
        if ":" in cpe:
            part, *cpe = cpe.split(":")
            res.append(part + "/" + str(len(cpe)))
        else:
            res.append(cpe)
    return ";".join(res)
