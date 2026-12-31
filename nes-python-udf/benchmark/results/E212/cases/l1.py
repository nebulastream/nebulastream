# Each iteration binds data to a dict, both branches rebind it to a str, and the str is used after the if.
def f(text):
    out = []
    for part in text.split(","):
        data = {"v": part}
        n = len(data["v"])
        if n > 1:
            data = data["v"].upper()
        else:
            data = data["v"] + "!"
        out.append(data + str(n))
    return ";".join(out)
