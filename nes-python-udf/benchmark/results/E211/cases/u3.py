# A dict that one path replaces with a list (tlhop_parser_cpe's results).
def f(text):
    r = {"a": 1}
    if text == "abc":
        r = [1, 2]
    return str(r)
