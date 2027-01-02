from datetime import datetime, date


def f(text):
    s, fmt = text.split(";;")
    out = []
    try:
        d = datetime.strptime(s, fmt)
        out.append(d.isoformat())
        out.append(d.strftime("%Y-%m-%d %H:%M:%S.%f|%z|%Z|%a %b %d %j"))
        out.append(d.date().strftime("%d/%m/%Y %A %f"))
        out.append(str(d.weekday()))
    except ValueError as err:
        out.append("ValueError " + str(err))
    return " / ".join(out)
