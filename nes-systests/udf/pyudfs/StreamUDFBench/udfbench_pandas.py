"""Vectorized versions of UDFBench scalar UDFs for CALLING_CONVENTION 'PANDAS' (NES) and Flink's Pandas UDFs: each takes a pandas.Series
of a whole batch and returns a Series with the result of the original scalar/<name>.py for each row. They follow the originals
exactly, also in odd cases: an empty string gives NULL, a part that is not a number gives -1, and a string without '-' is sliced as
the original's find/rfind of -1 slices it. benchmark/flink/check_pandas_udfs.py compares them with the originals on the data."""
import numpy as np
import pandas as pd


def _to_int(parts):
    # int() of the original: digits with optional sign and spaces; anything else is -1.
    stripped = parts.str.strip()
    valid = stripped.str.fullmatch(r"[+-]?\d+").fillna(False).astype(bool)
    out = pd.Series(-1, index=parts.index, dtype="int64")
    out[valid] = stripped[valid].astype("int64")
    return out


def _result(values, s):
    # None and '' give NULL, as `if arg:` in the originals.
    return values.astype("object").where(s.notna() & (s != ""), None)


def lowerize(val):
    # As Python objects: with pandas 3, whose strings are Arrow strings, str.lower follows Arrow's Unicode rules, which differ from
    # Python's for a final sigma and the Turkish dotted I (2 of the 48,448 titles of the tiny data).
    return _result(val.astype("object").str.lower(), val)


def extractyear(arg):
    dashes = arg.str.count("-").fillna(0)
    head = arg.str.split("-", n=1).str[0].where(dashes > 0, arg.str[:-1])
    return _result(_to_int(head.fillna("")), arg)


def extractmonth(arg):
    dashes = arg.str.count("-").fillna(0)
    middle = arg.str.split("-").str[1:-1].str.join("-")
    part = middle.where(dashes >= 2, pd.Series("", index=arg.index).where(dashes == 1, arg.str[:-1]))
    return _result(_to_int(part.fillna("")), arg)


def extractday(arg):
    return _result(_to_int(arg.str.rsplit("-", n=1).str[-1].fillna("")), arg)


def log_10(x):
    # math.log10 for positive values; the original turns the exception of 0, a negative value and None into 0.0. A NULL arrives as
    # NaN, which gives 0.0 as None does in the original (a NaN value itself would give nan there).
    values = pd.to_numeric(x, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    out = np.zeros(len(values))
    positive = values > 0
    out[positive] = np.log10(values[positive])
    return pd.Series(out, index=x.index)


_EURO_EQUALS = {"EUR": 1.00, "": 1.00, "NOK": 11.59, "AUD": 1.63, "CAD": 1.44, "$": 1.09, "USD": 1.09, "GBP": 0.85, "CHF": 0.98,
                "ZAR": 20.41, "SGD": 1.47, "INR": 89.61}


def converttoeuro(x, y):
    # NULL in x or y gives NULL, an unknown currency 0.0 (the original's KeyError), otherwise x divided by the rate.
    rate = y.map(_EURO_EQUALS)
    out = (x.astype("float64") / rate).where(rate.notna(), 0.0)
    return out.astype("object").where(x.notna() & y.notna(), None)
