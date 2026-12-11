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

import re
import subprocess
import sys

license_text = """/*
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
"""

license_text_cmake = (
"""# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""
)

COLOR_RED_BOLD = "\033[1;31m"
COLOR_RESET = "\033[0m"

INGORED_ENDINGS = {
    "clang-format",
    "clang-tidy",
    "csv",
    "disabled",
    "dockerfile",
    "dockerignore",
    "dummy",
    "env",
    "gdbinit",
    "gitignore",
    "mailmap",
    "json",
    "kts",
    "md",
    "md5",
    "patch",
    "png",
    "properties",
    "svg",
    "test",
    "txt",
    "xml",
    "yaml",
    "zip",
    "bin",
    "sql",
    "nesql",
    "nix",
    "lock",
    # StableHLO modules, test models for model inference on the TPU.
    "mlir",
    "nes",
    "jsonl",
    "onnx",
    "pb",
    "pbtxt",
    "meta",
    "tflite",
    "pdmodel",
    "pdiparams",
    "gitkeep",
    "gitattributes",
    "html",
    "scss",
}

VENDORED_FILES = {
    # TensorFlow SavedModel checkpoint shards have no usable suffix (`.index`,
    # `.data-00000-of-00001`); they are binary fixtures for ModelLoaderTest.
    "nes-inference/tests/testdata/tiny_savedmodel/variables/variables.index",
    "nes-inference/tests/testdata/tiny_savedmodel/variables/variables.data-00000-of-00001",
    "cmake/CodeCoverage.cmake",
    "cmake/corrosion/CMakeLists.txt",
    "cmake/corrosion/cmake/Corrosion.cmake",
    "cmake/corrosion/cmake/CorrosionGenerator.cmake",
    "cmake/corrosion/cmake/FindRust.cmake",
    "nes-systests/utils/SystestPlugin/NES-Systest-Runner/gradlew",
    "nes-systests/utils/SystestPlugin/NES-Systest-Runner/gradlew.bat",
    "vcpkg/vcpkg-registry/ports/llvm/portfile.cmake",
    "vcpkg/vcpkg-registry/ports/cpptrace/portfile.cmake",
    "vcpkg/vcpkg-registry/ports/libuuid/CMakeLists.txt",
    "vcpkg/vcpkg-registry/ports/libuuid/config.linux.h",
    "vcpkg/vcpkg-registry/ports/libuuid/portfile.cmake",
    "vcpkg/vcpkg-registry/ports/libuuid/unofficial-libuuid-config.cmake.in",
}

VENDORED_PREFIXES = (
    # The API headers of the supported TensorRT releases (Apache 2.0, see the LICENSE next to them), for the GPU backend of model inference.
    "nes-inference/runtime/thirdparty/tensorrt-",
    # The C API of PJRT (Apache 2.0, see the LICENSE next to it), for the TPU backend of model inference.
    "nes-inference/runtime/thirdparty/pjrt/",
)

if __name__ == "__main__":

    git_ls_files = subprocess.run(["git", "ls-files"], capture_output=True, text=True, check=True)

    result = True

    files = git_ls_files.stdout.split("\n")
    for filename in files:
        filename = filename.strip()

        suffix = filename.split(".")[-1]

        if filename in VENDORED_FILES or filename.startswith(VENDORED_PREFIXES):
            pass
        elif suffix in {"cpp", "proto", "java", "g4", "inc", "rs"} or filename.endswith(".cpp.in") or filename.endswith(".hpp.in"):
            with open(filename, "r", encoding="utf-8") as fp:
                content = fp.read()
                if not content.startswith(license_text):
                    print(f'{COLOR_RED_BOLD}Error{COLOR_RESET}: file lacks license preamble: {filename}:1')
                    result = False
        elif suffix in {"h", "hpp"} or filename.endswith(".inc.in"):
            with open(filename, "r", encoding="utf-8") as fp:
                content = fp.read()
                # Use regex to match the license text followed by any number of newlines and #pragma once
                pattern = re.escape(license_text) + r'\s*#pragma once\s*'
                if not re.match(pattern, content, re.DOTALL):
                    print(f'{COLOR_RED_BOLD}Error{COLOR_RESET}: file lacks license preamble followed by #pragma once: {filename}:1')
                    result = False
        elif filename.endswith("CMakeLists.txt") or suffix == "cmake":
            with open(filename, "r", encoding="utf-8") as fp:
                content = fp.read()
                if not content.startswith(license_text_cmake):
                    print(f'{COLOR_RED_BOLD}Error{COLOR_RESET}: file lacks license preamble: {filename}:1')
                    result = False
        elif suffix in {"sh", "py", "bats", "toml", "ini", "bash"}:
            with open(filename, "r", encoding="utf-8") as fp:
                content = fp.read()
                if license_text_cmake not in content:
                    print(f'{COLOR_RED_BOLD}Error{COLOR_RESET}: file lacks license preamble (potentially after shebang): {filename}:3')
                    result = False
        elif suffix in INGORED_ENDINGS or "." not in filename or filename.startswith(".github"):
            pass
        else:
            print(f'{COLOR_RED_BOLD}Error{COLOR_RESET}: check_preamble.py does not know how to check file for license preamble, pls fix: {filename}:3')
            result = False

    if not result:
        sys.exit(1)

sys.exit(0)
