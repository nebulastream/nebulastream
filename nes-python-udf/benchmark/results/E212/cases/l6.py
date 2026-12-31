# Nested loops: the inner loop variable is rebound to an int in a branch.
def f(text):
    total = 0
    for word in text.split(","):
        for ch in word:
            if ch.isdigit():
                ch = int(ch)
                total += ch
    return str(total)
