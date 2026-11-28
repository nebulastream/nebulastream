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

#include <optional>
#include <string>
#include <vector>
#include <PythonUdfFilesystem.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

/// An on-disk cache of compiled Codon UDFs, so that a process that registers an unchanged UDF again (a rerun of a query
/// or a test) does not compile it again.
///
/// The key is a hash of the generated UDF source (with the entry point name replaced, as it counts the UDFs of a
/// process), the import paths, the numerics mode, the environment variables that change the compile, and the identity
/// (path, size, modification time) of the executable and of the Codon plugin libraries, which contain Codon, its stdlib
/// and the plugin modules. An entry also lists each file that the compile read or looked for on disk (UDF modules,
/// CPython library modules, overlays) with a hash of its content, or as absent. An entry is used only if each listed
/// file is unchanged and each absent file is still absent.
///
/// NES_UDF_CACHE=0 turns the cache off. NES_UDF_CACHE_DIR sets the directory (default:
/// $XDG_CACHE_HOME/nebulastream/udf-cache or ~/.cache/nebulastream/udf-cache). NES_UDF_CACHE_MAX_MB limits its size
/// (default 4096); the least recently used entries are removed first.
namespace CodonCompileCache
{

/// The key of a compile, or nullopt if the cache is off. `source` is the generated source; `symbol` is its entry point;
/// `libraries` are the Codon plugin libraries that the compiler loaded.
std::optional<std::string> key(
    const std::string& source,
    const std::string& symbol,
    const std::vector<std::string>& importPaths,
    bool pythonCompat,
    const std::vector<std::string>& libraries);

/// The compiled UDF of `key`, if an entry exists and its files are unchanged. Its symbol is the one of the stored compile.
std::optional<CompiledInlineUdf> lookup(const std::string& key);

/// Stores a compiled UDF. Errors are logged and ignored: the cache only saves time.
void store(const std::string& key, const CompiledInlineUdf& compiled, const std::vector<CodonFileAccess>& fileAccesses);

}

}
