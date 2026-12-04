# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and

"""slice_rows as its own module: an INLINE table UDF after register_slice, when that has another execution (table UDFs exist only as INLINE)."""


def slice_rows(slice_part, start, size):
    """The rows of kaggle_slices.register_rows for a slice that register_slice gave."""
    yield int(start) + 2, slice_part
    yield int(start) + int(size) + 1, b""
