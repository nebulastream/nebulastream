# A record field that changes from an int to a str.
def f(text):
    row = {"name": text, "size": len(text)}
    if len(text) > 2:
        row["size"] = "big"
    return str(row["size"]) + " " + row["name"]
