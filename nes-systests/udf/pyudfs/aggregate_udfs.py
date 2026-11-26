# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Aggregate UDFs (CREATE AGGREGATE FUNCTION): the `lower` of each. NES keeps the argument rows of a group and window, and calls
lower once with them: state.rows.<argument> is a numpy array for a numeric argument and a list of str (or of bytes, for a BYTES
argument) for a VARSIZED one; len(state.rows) is the number of rows. The order of the rows is not defined."""

import numpy as np


def total(state):
    """The sum of an INT64 argument."""
    return int(state.rows.v.sum())


def count_rows(state):
    return len(state.rows)


def weighted_mean(state):
    """Two numeric arguments of different types."""
    weights = state.rows.w
    return float((state.rows.v * weights).sum() / weights.sum())


def words(state):
    """A VARSIZED argument as a list of str, sorted, because the order of the rows is not defined."""
    return "|".join(sorted(state.rows.word))


def byte_count(state):
    """A VARSIZED BYTES argument as a list of bytes."""
    n = 0
    for blob in state.rows.blob:
        n += len(blob)
    return n


def sorted_ids(state):
    """A VARSIZED result made with numpy: the ids in ascending order as int64 bytes."""
    return np.sort(state.rows.id).tobytes()


def explode_ids(ids):
    """A table-valued UDF that turns the bytes of sorted_ids back into one row per id."""
    for value in np.frombuffer(ids, dtype=np.int64):
        yield int(value)
