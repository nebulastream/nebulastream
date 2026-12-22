#!/usr/bin/env python3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Runs pytest in a directory of the runfiles tree, for py_test targets (e.g. //nes-conn-test:conntest-runner-tests):
run_pytest.py <directory> <pytest arguments>. Paths in --harness=PATH become absolute before the change of directory."""

import os
import sys

import pytest

if __name__ == "__main__":
    directory, arguments = sys.argv[1], sys.argv[2:]
    arguments = [
        "--harness=" + os.path.abspath(a.removeprefix("--harness=")) if a.startswith("--harness=") else a for a in arguments
    ]
    os.chdir(directory)
    sys.exit(pytest.main(arguments))
