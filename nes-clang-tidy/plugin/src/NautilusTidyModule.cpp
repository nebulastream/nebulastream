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
/// The clang-tidy module `nautilus`: checks for C++ code that Nautilus traces incorrectly or inefficiently.

#include <NautilusTidyUtils.hpp>

namespace nes::tidy
{
namespace
{
class NautilusModule : public clang::tidy::ClangTidyModule
{
public:
    void addCheckFactories(ClangTidyCheckFactories& factories) override
    {
        registerJumpOverTracedDestructorCheck(factories);
        registerLoopWithoutStaticIterationCheck(factories);
        registerTracedBranchReturnsCheck(factories);
        registerTracedBranchTailCollisionCheck(factories);
    }
};
}
}

// NOLINTNEXTLINE(cert-err58-cpp): registration of the module with clang-tidy at load time
static clang::tidy::ClangTidyModuleRegistry::Add<nes::tidy::NautilusModule>
    registerNautilusModule("nautilus-module", "Checks for C++ code that Nautilus traces incorrectly or inefficiently.");
