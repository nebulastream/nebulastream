# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

include("${PROJECT_SOURCE_DIR}/nes-python-udf/codon-sdk/cmake/NESCodonPlugin.cmake")

find_package(simdutf CONFIG REQUIRED)

# Python builtins that Codon's stdlib lacks. NES star-imports the nes_compat module into every Codon UDF
# module while this plugin is loaded (see PythonUdfFilesystem.cpp). simdutf does the UTF-8 and ASCII scans and decodes
# clean base64, and libc does strftime and strptime for the shadowed time and datetime modules (src/CompatNative.cpp).
add_codon_extension_plugin(nes-codon-compat-plugin
    PLUGIN_NAME compat
    CODON_PATH "${CMAKE_CURRENT_SOURCE_DIR}/codon"
    ADDITIONAL_SOURCES src/CompatNative.cpp
    NATIVE_SYMBOLS
        nes_compat_valid_utf8
        nes_compat_valid_ascii
        nes_compat_b64decode
        nes_compat_strftime
        nes_compat_strptime
    NATIVE_SYMBOL_HEADERS CompatNative.hpp
    LINK_LIBRARIES simdutf::simdutf)
target_include_directories(nes-codon-compat-plugin PRIVATE src)
