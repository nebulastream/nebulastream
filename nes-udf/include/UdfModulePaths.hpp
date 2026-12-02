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

#include <string>
#include <vector>

namespace NES
{

/// Where the code that a Python UDF imports is: directories on the machine that compiles (INLINE) or runs the UDF.
struct UdfModulePaths
{
    /// The modules of the user (IMPORT_PATHS).
    std::vector<std::string> imports;
    /// Pure-Python libraries for COMPILER CODON, searched after Codon's own modules (LIBRARY_PATHS).
    std::vector<std::string> libraries;
    /// Replacements for parts of these libraries (OVERLAY_PATHS), see nes-python-udf/codon-overlays/README.md.
    std::vector<std::string> overlays;

    bool operator==(const UdfModulePaths&) const = default;
};

/// `paths` with the import paths `more` after its own, without duplicates.
[[nodiscard]] UdfModulePaths withImportPaths(UdfModulePaths paths, const std::vector<std::string>& more);

}
