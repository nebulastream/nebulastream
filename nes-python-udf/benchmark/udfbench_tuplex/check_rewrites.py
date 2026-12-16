# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Checks each Tuplex rewrite in this folder against the original UDFBench function, in CPython (E200).

For each rewrite: on the ASCII rows of its input (rows with a NULL argument skipped, as tuplex_case.py), the original
result must equal the rewrite's result, where a row that raises in the rewrite takes the value of EXCEPT (the Tuplex
resolver). Rows where the original raises are left out (Tuplex drops them too). Prints one line per UDF; exit 1 if
any differs.
"""

import importlib.util
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "udfbench_numba"))
import udfs  # noqa: E402

REWRITTEN = sorted(name[:-3] for name in os.listdir(HERE) if name.endswith(".py") and name[:-3] in udfs.UDFS)


def load(name):
    spec = importlib.util.spec_from_file_location("tuplex_" + name, os.path.join(HERE, name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return getattr(module, name), module.EXCEPT


def ascii_rows(name):
    return [(None, *row) for row in udfs.inputs(name) if all(value is not None for value in row)
            and all(not isinstance(value, str) or (value.isascii() and "\x00" not in value) for value in row)]


def main():
    failed = False
    for name in REWRITTEN:
        original, (rewrite, resolver) = udfs.function(name), load(name)
        rows, compared, differ, resolved = ascii_rows(name), 0, [], 0
        for row in rows:
            try:
                expected = original(*row)
            except Exception:  # noqa: BLE001 - dropped by Tuplex too
                continue
            try:
                got = rewrite(*row)
            except Exception:  # noqa: BLE001 - the resolver's value
                got, resolved = resolver(*row), resolved + 1
            compared += 1
            if got != expected or type(got) is not type(expected):
                differ.append((row[1:], expected, got))
        failed |= bool(differ)
        print(f"{name:18s} rows {len(rows):6d} compared {compared:6d} resolved {resolved:6d} differ {len(differ)}"
              + (f" first {differ[0]!r:.150}" if differ else ""))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
