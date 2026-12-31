# if/elif/else that rebind a variable in every branch, the elif in a nested if (tuplex_zillow_extract_price).
def f(text):
    p = 0
    if text == "abc":
        p = 1
    elif len(text) > 3:
        p = 2
    else:
        p = len(text) + 10
    return str(p)
