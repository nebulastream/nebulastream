"""E204: the parts of the five Tuplex benchmark UDFs that Codon runs slower than CPython or Tuplex, one function each.
Each function takes the arguments of its case (case_entry or udf) and does one part of the UDF."""
import re
import string


# zillow_zipcode: udf = lambda x: '%05d' % int(x['postal_code'])
def zip_full(postal_code):
    return '%05d' % int({"postal_code": postal_code}['postal_code'])


def zip_dict(postal_code):
    return {"postal_code": postal_code}['postal_code']


def zip_int(postal_code):
    return int(postal_code)


def zip_percent(postal_code):
    return '%05d' % len(postal_code)


def zip_rjust(postal_code):
    return str(int(postal_code)).rjust(5, '0')


def zip_zfill(postal_code):
    return str(int(postal_code)).zfill(5)


# flights_format_time: udf = lambda x: '{:02}:{:02}'.format(int(x / 100), x % 100) if x else None
def time_full(x):
    return '{:02}:{:02}'.format(int(x / 100), x % 100) if x else None


def time_format_one(x):
    return '{:02}'.format(x % 100)


def time_str_concat(x):
    return str(int(x / 100)).zfill(2) + ':' + str(x % 100).zfill(2)


def time_fstring(x):
    return f'{int(x / 100):02}:{x % 100:02}'


def time_str(x):
    return str(x)


# dirty_zillow_price_resolver: udf = lambda x: int(re.sub('[^0-9.]*', '', x['price']))
def price_full(price):
    return int(re.sub('[^0-9.]*', '', {"price": price}['price']))


def price_sub(price):
    return re.sub('[^0-9.]*', '', price)


def price_sub_plus(price):
    return re.sub('[^0-9.]+', '', price)


def price_loop(price):
    out = ''
    for c in price:
        if c in '0123456789.':
            out += c
    return out


# flights_filter_defunct: filterDefunctFlights({"Year": year, "AirlineYearDefunct": airline_year_defunct})
def defunct_full(year, airline_year_defunct):
    row = {"Year": year, "AirlineYearDefunct": airline_year_defunct}
    if row['AirlineYearDefunct']:
        return int(row['Year']) < int(row['AirlineYearDefunct'])
    return True


def defunct_nodict(year, airline_year_defunct):
    if airline_year_defunct:
        return int(year) < int(airline_year_defunct)
    return True


def defunct_dict_only(year, airline_year_defunct):
    return len({"Year": year, "AirlineYearDefunct": airline_year_defunct})


# flights_capwords: udf = lambda x: string.capwords(x) if x else None
def cap_full(x):
    return string.capwords(x) if x else None


def cap_split_join(x):
    return ' '.join(w.capitalize() for w in x.split())


def cap_split(x):
    return len(x.split())


def cap_capitalize(x):
    return x.capitalize()
