# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Table-valued UDFs (CREATE FUNCTION ... RETURNS TABLE): each yields or returns any number of rows per call."""


def split_words(text):
    """One row (word, position) per word."""
    for position, word in enumerate(text.split()):
        yield word, position


def count_up(n):
    """The numbers 0..n-1, one column: a row is a plain value. NULL gives no rows."""
    if n is None:
        return
    for i in range(n):
        yield i


def halves(n):
    """(n, n / 2 or None if n is odd): None in a nullable column is NULL."""
    yield n, (n / 2 if n % 2 == 0 else None)


def as_list(n):
    """Returns a list instead of yielding."""
    return [(str(i), i * i) for i in range(n)]


def fail_on_negative(n):
    if n < 0:
        raise ValueError(f"negative input {n}")
    yield n
