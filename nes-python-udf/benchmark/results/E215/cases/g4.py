# An annotated parameter rebound to a list in a nested if, returned through a `-> str` annotation
# (dbmdz_parse_facebook_links).
def pick(dest: str) -> str:
    parts = dest.split("=")
    if len(parts) > 1:
        if parts[0] == "u":
            dest = parts[1].split("+")
    return dest


def f(text):
    result = pick(text)
    return result if isinstance(result, str) else "|".join(result)
