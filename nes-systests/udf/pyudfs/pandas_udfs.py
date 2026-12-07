"""UDFs with CALLING_CONVENTION 'PANDAS' for udf/PythonUdfPandas.test: each gets a pandas.Series per argument for a whole batch and
returns a Series, array or list of the same length (None or NaN for NULL)."""


def add_one(i):
    return i + 1


def scale(x, factor):
    return x * factor


def upper(s):
    return s.str.upper()


def is_long(s):
    return s.str.len().fillna(0) > 2


def as_list(i):
    return [v * 10 for v in i]


def wrong_length(i):
    return i.iloc[:1]


def not_a_series(i):
    return 5
