import json


def f(text):
    d = json.loads(text)
    out = []
    out.append(str(d.get("missing") is None))
    out.append(str(d.get("n") is None))
    out.append(str(d.get("a") is not None))
    out.append(str(d.get("missing", 3)))
    out.append(str(d["n"] is None))
    v = d.get("a")
    if v is None:
        out.append("a-none")
    else:
        out.append("a=" + str(v))
    items = json.loads("[1, null, \"x\"]")
    out.append(",".join("N" if x is None else str(x) for x in items))
    return "|".join(out)
