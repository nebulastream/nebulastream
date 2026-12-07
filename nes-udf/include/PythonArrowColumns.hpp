/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

namespace NES
{

/// Converts between pyarrow columns and the Python values of UDF arguments and results, for the Python UDFs that run on Arrow
/// batches: VARSIZED is `binary` and CHAR `fixed_size_binary(1)`, offered as bytes to a parameter declared with BYTES in
/// CREATE FUNCTION and as str, failing on invalid UTF-8, to any other. Expects pyarrow imported as `pa`.
///  - _binary_column / _char_column: the values of a VARSIZED / CHAR column as a list.
///  - _binary / _char: a VARSIZED / CHAR result as bytes, raising for anything but bytes or str (of one byte for CHAR).
constexpr const char* PythonArrowColumnsSource = R"(

def _binary_column(column, as_bytes):
    # Casting to string validates UTF-8.
    return column.to_pylist() if as_bytes else column.cast(pa.string()).to_pylist()


def _char_column(column, as_bytes):
    # Decoding a single byte as UTF-8 fails for anything but ASCII.
    values = column.to_pylist()
    return values if as_bytes else [None if v is None else v.decode() for v in values]


def _char(value):
    value = _binary(value)
    if len(value) != 1:
        raise ValueError("a CHAR UDF must return one byte, not " + str(len(value)))
    return value


def _binary(value):
    if isinstance(value, str):
        return value.encode()
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    raise TypeError("a VARSIZED UDF must return bytes or str, not " + type(value).__name__)


# CALLING_CONVENTION 'PANDAS': a column as a pandas.Series. VARSIZED and CHAR become str (the cast validates UTF-8); numbers and
# booleans become what pyarrow makes of them, e.g. an integer column with NULLs a float Series with NaN.
def _pandas_column(column):
    if pa.types.is_fixed_size_binary(column.type):
        column = column.cast(pa.binary())
    if pa.types.is_binary(column.type):
        column = column.cast(pa.string())
    return column.to_pandas()


# The values that a PANDAS UDF returned for a batch of `rows` rows (a Series, an array or a list; None and NaN are NULL), as an
# Arrow array of `arrow_type`.
def _pandas_result(values, arrow_type, rows, name):
    try:
        count = len(values)
    except TypeError:
        raise TypeError("the PANDAS UDF " + name + " must return a Series, array or list, not " + type(values).__name__) from None
    if count != rows:
        raise ValueError("the PANDAS UDF " + name + " returned " + str(count) + " values for " + str(rows) + " rows")
    if pa.types.is_fixed_size_binary(arrow_type):
        return pa.array([None if v is None or v != v else _char(v) for v in values], type=arrow_type)
    if pa.types.is_binary(arrow_type):
        try:
            return pa.array(values, type=pa.string(), from_pandas=True).cast(pa.binary())
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            return pa.array([None if v is None or v != v else _binary(v) for v in values], type=arrow_type)
    return pa.array(values, type=arrow_type, from_pandas=True)


# As _pandas_result, but as a list for the writers of the raw protocols of the UDF process, which do not use pyarrow: None for a NULL
# (None or NaN), and each other value through `convert` (int, float, bool), or unchanged for VARSIZED and CHAR.
def _pandas_list(values, rows, name, convert):
    try:
        count = len(values)
    except TypeError:
        raise TypeError("the PANDAS UDF " + name + " must return a Series, array or list, not " + type(values).__name__) from None
    if count != rows:
        raise ValueError("the PANDAS UDF " + name + " returned " + str(count) + " values for " + str(rows) + " rows")
    values = values.tolist() if hasattr(values, "tolist") else list(values)
    return [None if v is None or v != v else (v if convert is None else convert(v)) for v in values]



)";

}
