# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Stand-in for CPython's warnings module in the library trials (regression.sh puts this directory first on
NES_CODON_PYTHON_PATH). CPython 3.14's warnings imports _py_warnings, which Codon does not parse ("non-default argument
'remove' follows default argument", _py_warnings.py:818). urllib.parse only calls warnings.warn; here it does nothing."""


def warn(message, category=None, stacklevel=1, source=None):
    pass
