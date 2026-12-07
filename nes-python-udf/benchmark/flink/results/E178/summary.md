UDFs with all 5 variants: 23 of 23 (left out, too few rows: converttoeuro, log_10)

| UDF | NES INLINE (Codon) | NES IN_PROCESS (CPython 3.14) | NES OUT_OF_PROCESS (CPython 3.14) | Flink thread (CPython 3.12, PEMJA) | Flink process (CPython 3.12, Beam) |
|---|---|---|---|---|---|
| extractclass | 1.6 | 2.8 | 5.9 | 3.5 | 10.5 |
| extractcode | 1.6 | 2.8 | 6.2 | 3.6 | 10.5 |
| extractfunder | 1.6 | 2.9 | 5.9 | 3.9 | 10.6 |
| extractid | 1.6 | 2.8 | 6.0 | 3.9 | 10.4 |
| extractyear | 2.6 | 4.2 | 8.3 | 4.1 | 10.3 |
| lowerize | 2.8 | 4.0 | 9.5 | 4.2 | 11.8 |
| extractday | 2.8 | 4.2 | 8.0 | 4.3 | 10.3 |
| extractmonth | 2.6 | 4.3 | 8.5 | 4.4 | 10.3 |
| cleandate | 2.7 | 4.8 | 9.6 | 4.5 | 10.7 |
| extractprojectid | 2.6 | 5.1 | 7.3 | 5.5 | 13.3 |
| addnoise | 2.6 | 5.6 | 7.1 | 5.6 | 11.2 |
| jsoncount | 2.4 | 5.5 | 7.5 | 7.2 | 15.5 |
| jsonparse | 2.2 | 6.6 | 6.4 | 8.1 | 14.2 |
| jpack | 5.4 | 12.7 | 16.1 | 11.0 | 22.0 |
| jaccard | 6.3 | 13.5 | 13.0 | 12.2 | 23.3 |
| jsort | 8.8 | 14.8 | 14.8 | 15.6 | 26.1 |
| removeshortterms | 9.0 | 20.5 | 18.6 | 19.5 | 30.7 |
| jsortvalues | 9.5 | 22.8 | 19.4 | 20.2 | 28.9 |
| clean | 12.3 | 31.8 | 27.4 | 29.0 | 34.8 |
| frequentterms | 20.7 | 63.6 | 72.3 | 56.4 | 65.3 |
| filterstopwords | 16.9 | 67.6 | 71.1 | 57.3 | 73.9 |
| keywords | 26.3 | 82.6 | 87.0 | 74.5 | 99.9 |
| stem | 624.6 | 3045.0 | 1937.5 | 3150.8 | 3056.8 |

Flink thread (CPython 3.12, PEMJA) / NES INLINE (Codon): geometric mean 2.27x, range 1.50-5.04x
Flink thread (CPython 3.12, PEMJA) / NES IN_PROCESS (CPython 3.14): geometric mean 1.04x, range 0.85-1.43x
Flink thread (CPython 3.12, PEMJA) / NES OUT_OF_PROCESS (CPython 3.14): geometric mean 0.76x, range 0.44-1.63x
Flink process (CPython 3.12, Beam) / NES INLINE (Codon): geometric mean 4.39x, range 2.84-6.78x
Flink process (CPython 3.12, Beam) / NES IN_PROCESS (CPython 3.14): geometric mean 2.01x, range 1.00-3.77x
Flink process (CPython 3.12, Beam) / NES OUT_OF_PROCESS (CPython 3.14): geometric mean 1.48x, range 0.90-2.22x
