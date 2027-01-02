# E220: strptime and strftime from libc

NES branch ls/udf-experiments, Codon fork 25086057 (port-version 63), no fork change. The compat plugin shadows Codon's
stdlib time.codon and datetime.codon (copies marked 'NES:') and adds:

- `time.strftime(format, t=None)` and `time.strptime(string, format)`, with `strftime_l` and `strptime_l` in a C locale
  of their own (src/CompatNative.cpp; CPython's default LC_TIME is also C).
- `time.gmtime` computed in Codon (civil_from_days), because NES does not link the Codon runtime's `seq_gmtime`.
- `date.strftime`, `datetime.strftime`, `date.strptime` and `datetime.strptime`. `%f` is the microsecond, `%z`, `%:z`
  and `%Z` are empty (naive objects), as in CPython's `_wrap_strftime`.
- strptime errors as CPython 3.14: `time data ... does not match format ...`, `unconverted data remains: ...`,
  `day N must be in range 1..M for month ... in year ...`. Defaults 1900-01-01 00:00:00, isdst -1.

Known differences from CPython's `_strptime.py` (glibc's parser): `%b` and `%B` both take full and abbreviated month
names, numbers may have leading spaces, format whitespace matches zero or more whitespace. strptime with `%f`, `%z`,
`%Z` or `%:z` raises NotImplementedError.

## Setup

- Probes: `E220/run_cases.sh <runner> E220/cases E220/rows.tsv /tmp/... t` (t1: time.strptime/strftime/gmtime,
  t2: datetime.strptime/strftime, 14 rows with matches, no-match, leftover data, Feb 30, %b, %y, %p).
- Regression: `taskset -c 8-15 nes-python-udf/benchmark/fuzz/regression.sh cmake-build-relwithdebinfo-libstdcxx-none
  psi-time nes-python-udf/benchmark/results/E220` from the repository root, compared with E218.

## Result

- t1 and t2: same as CPython.
- Regression: real UDFs ok 176 → 181, reject 40 → 35 (cmsspark_unix2human, goodreads_string_to_datetime,
  pamepi_fix_date, zhihu_split_date, sumeh_check_date_between). No other change: diff-compat ok 267, repros ok 105,
  urllib ok 9, benchmark ok 28.
