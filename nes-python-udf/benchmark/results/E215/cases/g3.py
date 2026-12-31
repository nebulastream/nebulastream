# getattr on a urlparse result with the attribute name from the input (redshift_aws_f_parse_url).
from urllib.parse import urlparse


def f(text):
    parsed = urlparse("https://User:Pw@Sub.Example.com:8443/a/b;p?q=1#frag")
    out = []
    for n in text.split(","):
        try:
            out.append(str(getattr(parsed, n)))
        except AttributeError as e:
            out.append("AttributeError " + str(e))
    return "|".join(out)
