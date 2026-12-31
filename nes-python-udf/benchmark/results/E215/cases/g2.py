# getattr with a name known only at run time, and with a default (static and run-time name).
class Point:
    def __init__(self, x, y):
        self.x = x
        self.y = y

    @property
    def norm(self):
        return abs(self.x) + abs(self.y)


def f(text):
    p = Point(len(text), -3)
    out = []
    for name in ("x", "y", "norm", "z"):
        try:
            out.append(str(getattr(p, name)))
        except AttributeError as e:
            out.append("AttributeError " + str(e))
    out.append(str(getattr(p, "x", 0)))
    out.append(str(getattr(p, "missing", -1)))
    key = text[:1]
    out.append(str(getattr(p, key, None)))
    return "|".join(out)
