import time


def f(text):
    s, fmt = text.split(";;")
    out = []
    try:
        t = time.strptime(s, fmt)
        out.append(f"{t.tm_year} {t.tm_mon} {t.tm_mday} {t.tm_hour} {t.tm_min} {t.tm_sec} {t.tm_wday} {t.tm_yday} {t.tm_isdst}")
        out.append(time.strftime("%Y%m%d %H:%M:%S %a %A %b %B %j %w %y %p %I %%", t))
    except ValueError as err:
        out.append("ValueError " + str(err))
    g = time.gmtime(len(s) * 86400 * 397 + 12345)
    out.append(time.strftime("%Y-%m-%d %H:%M:%S %a %j", g))
    return " / ".join(out)
