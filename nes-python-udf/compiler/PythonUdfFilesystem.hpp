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
#include <UdfModulePaths.hpp>

namespace NES
{
/// A file that Codon looked for while it compiled a UDF, and whether it was a regular file on disk then. A compile reads
/// UDF modules, CPython library modules and overlays from disk; the compile cache checks these again before it reuses
/// the result. Plugin modules and Codon's stdlib come from the binaries and are not listed.
struct CodonFileAccess
{
    std::string path;
    bool present;
};

struct CodonCompilationResult
{
    std::string llvmBitcode;
    double parseMilliseconds;
    double compileMilliseconds;
    double optimizeMilliseconds;
    /// Parts of compileMilliseconds: Codon's IR passes, the translation to LLVM IR, and the link with the base module and the rest.
    double irPassesMilliseconds = 0;
    double llvmIrMilliseconds = 0;
    double linkMilliseconds = 0;
    /// Outside of parse, compile and optimize: Codon's bitcode of the UDF, the setup of the persistent compiler (stdlib, at the first UDF),
    /// the return to the base state, and the import of new modules into the base state.
    double bitcodeMilliseconds = 0;
    double setupMilliseconds = 0;
    double restoreMilliseconds = 0;
    double extendBaseMilliseconds = 0;
    std::vector<CodonFileAccess> fileAccesses = {};
};

/// Compiles a generated UDF source whose exported entry point is `entrySymbol`, with Codon's Python numerics if
/// `pythonCompat` (PYTHON_COMPAT) is set and its C numerics otherwise.
CodonCompilationResult compileWithCodon(
    const std::string& sourcePath,
    const std::string& source,
    const std::string& entrySymbol,
    const UdfModulePaths& modulePaths,
    bool pythonCompat);
}
