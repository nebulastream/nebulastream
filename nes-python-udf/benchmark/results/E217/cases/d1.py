import json


def f(text):
    d = json.loads(text)
    out = []
    out.append(str(len(d)))
    out.append(",".join(str(k) for k in d))
    out.append(str("a" in d) + str("zz" in d))
    try:
        out.append(str(d["zz"]))
    except KeyError:
        out.append("KeyError")
    d["new"] = 5
    d[7] = "seven"
    out.append(json.dumps(d))
    out.append(str(d[7]))
    del d["new"]
    out.append(str(d.pop("a", "no-a")))
    out.append(str(d.setdefault("s", [1, 2])))
    out.append(repr(d))
    return "|".join(out)
