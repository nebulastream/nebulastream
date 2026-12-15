# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# clang-tidy checks for C++ code that Nautilus traces incorrectly or inefficiently (see README.md).
#
# NES_NAUTILUS_LINT          builds the checks as a clang-tidy plugin and as a compiler plugin, registers their tests and the
#                            targets tidy-nautilus / tidy-nautilus-changed
# NES_NAUTILUS_LINT_COMPILER also runs the checks in every compilation of NebulaStream's C++ targets (compiler plugin)
option(NES_NAUTILUS_LINT "Build the Nautilus clang-tidy checks (needs libclang-${LLVM_TOOLCHAIN_VERSION}-dev)" OFF)
option(NES_NAUTILUS_LINT_COMPILER "Run the Nautilus checks while compiling (needs NES_NAUTILUS_LINT and clang ${LLVM_TOOLCHAIN_VERSION})" ON)

if (NOT NES_NAUTILUS_LINT)
    return()
endif ()

set(NES_CLANG_DEV_PREFIX "/usr/lib/llvm-${LLVM_TOOLCHAIN_VERSION}" CACHE PATH
        "Prefix of the clang development files (libclang-${LLVM_TOOLCHAIN_VERSION}-dev) for the Nautilus checks")
set(NES_CLANG_DEV_INCLUDE_DIRS "${NES_CLANG_DEV_PREFIX}/include" CACHE STRING
        "Include directories of the LLVM, clang and clang-tidy headers for the Nautilus checks")
if (NOT EXISTS "${NES_CLANG_DEV_PREFIX}/lib/libclangTidy.a")
    message(FATAL_ERROR "NES_NAUTILUS_LINT: ${NES_CLANG_DEV_PREFIX}/lib/libclangTidy.a not found. Install the clang development files "
            "with 'sudo apt install libclang-${LLVM_TOOLCHAIN_VERSION}-dev', or point NES_CLANG_DEV_PREFIX at them.")
endif ()

find_program(NES_NAUTILUS_CLANG_TIDY NAMES clang-tidy-${LLVM_TOOLCHAIN_VERSION} clang-tidy)
if (NOT NES_NAUTILUS_CLANG_TIDY)
    message(FATAL_ERROR "NES_NAUTILUS_LINT: clang-tidy-${LLVM_TOOLCHAIN_VERSION} not found")
endif ()

# The plugins are built like clang and clang-tidy, which load them, not like NebulaStream (no sanitizers, no libc++, no -march)
include(ExternalProject)
set(NAUTILUS_PLUGIN_DIR ${CMAKE_CURRENT_BINARY_DIR}/plugin)
set(NAUTILUS_TIDY_PLUGIN ${NAUTILUS_PLUGIN_DIR}/libNautilusTidy.so)
set(NAUTILUS_COMPILER_PLUGIN ${NAUTILUS_PLUGIN_DIR}/libNautilusClangPlugin.so)
string(REPLACE ";" "|" NAUTILUS_INCLUDE_DIRS_ARG "${NES_CLANG_DEV_INCLUDE_DIRS}")
ExternalProject_Add(nes-nautilus-clang-tidy-plugins
        SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR}/plugin
        BINARY_DIR ${NAUTILUS_PLUGIN_DIR}
        LIST_SEPARATOR |
        CMAKE_ARGS
            -DCMAKE_BUILD_TYPE=Release
            -DCMAKE_CXX_COMPILER=/usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION}
            -DCLANG_DEV_PREFIX=${NES_CLANG_DEV_PREFIX}
            -DCLANG_DEV_INCLUDE_DIRS=${NAUTILUS_INCLUDE_DIRS_ARG}
            -DCLANG_RUNTIME_LIBRARY_DIR=/usr/lib/llvm-${LLVM_TOOLCHAIN_VERSION}/lib
        INSTALL_COMMAND ""
        BUILD_ALWAYS ON
        BUILD_BYPRODUCTS ${NAUTILUS_TIDY_PLUGIN} ${NAUTILUS_COMPILER_PLUGIN})

if (NES_ENABLES_TESTS)
    add_test(NAME nautilus-clang-tidy-checks
            COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/test/run-tests.sh
                ${NES_NAUTILUS_CLANG_TIDY} ${NAUTILUS_TIDY_PLUGIN}
                /usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION} ${NAUTILUS_COMPILER_PLUGIN})
endif ()

# tidy-nautilus: only the Nautilus checks, only on translation units that include a Nautilus header
# tidy-nautilus-changed: the same, only for the translation units affected by the changes since origin/main
foreach (mode all changed)
    set(target tidy-nautilus)
    set(extra)
    if (mode STREQUAL "changed")
        set(target tidy-nautilus-changed)
        set(extra --changed)
    endif ()
    add_custom_target(${target}
            COMMAND ${CMAKE_SOURCE_DIR}/scripts/tidy-nautilus.sh ${CMAKE_BINARY_DIR}
                --plugin ${NAUTILUS_TIDY_PLUGIN} --clang-tidy ${NES_NAUTILUS_CLANG_TIDY} ${extra}
            WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
            USES_TERMINAL
            COMMENT "Running the Nautilus clang-tidy checks")
    add_dependencies(${target} nes-nautilus-clang-tidy-plugins nes-codegen)
endforeach ()

if (NOT NES_NAUTILUS_LINT_COMPILER)
    return()
endif ()
# The compiler plugin can only be loaded by the clang it was built against
execute_process(COMMAND /usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION} -dumpversion OUTPUT_VARIABLE plugin_clang_version
        OUTPUT_STRIP_TRAILING_WHITESPACE)
if (NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang" OR NOT CMAKE_CXX_COMPILER_VERSION VERSION_EQUAL plugin_clang_version)
    message(FATAL_ERROR "NES_NAUTILUS_LINT_COMPILER: the compiler plugin is built for clang ${plugin_clang_version} "
            "(/usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION}), but the build uses ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}. "
            "Set NES_NAUTILUS_LINT_COMPILER=OFF and use the tidy-nautilus targets instead.")
endif ()

# Adds the compiler plugin to every C++ target of NebulaStream, at the end of the configuration, when all targets exist. The
# plugin path is a global property: the deferred call runs in the top-level directory, which does not see this directory's
# variables, and a deferred call expands variable references in its arguments only when it runs.
set_property(GLOBAL PROPERTY NES_NAUTILUS_COMPILER_PLUGIN ${NAUTILUS_COMPILER_PLUGIN})
function(nes_nautilus_lint_add_compiler_plugin directory)
    get_property(plugin GLOBAL PROPERTY NES_NAUTILUS_COMPILER_PLUGIN)
    get_property(targets DIRECTORY ${directory} PROPERTY BUILDSYSTEM_TARGETS)
    foreach (target ${targets})
        get_target_property(type ${target} TYPE)
        get_target_property(imported ${target} IMPORTED)
        if (imported OR NOT type MATCHES "^(STATIC_LIBRARY|SHARED_LIBRARY|MODULE_LIBRARY|OBJECT_LIBRARY|EXECUTABLE)$")
            continue()
        endif ()
        # No $<COMPILE_LANGUAGE:CXX> here: BuildInfo.hpp embeds the compile options, where that expression has no value.
        # In C files the plugin loads, but the checks only run on C++.
        target_compile_options(${target} PRIVATE
                "SHELL:-fplugin=${plugin}"
                "SHELL:-Xclang -add-plugin -Xclang clang-tidy"
                "SHELL:-Xclang -plugin-arg-clang-tidy -Xclang -checks=-*,nautilus-*")
        add_dependencies(${target} nes-nautilus-clang-tidy-plugins)
    endforeach ()
    get_property(subdirectories DIRECTORY ${directory} PROPERTY SUBDIRECTORIES)
    foreach (subdirectory ${subdirectories})
        nes_nautilus_lint_add_compiler_plugin(${subdirectory})
    endforeach ()
endfunction()
cmake_language(DEFER DIRECTORY ${CMAKE_SOURCE_DIR} CALL nes_nautilus_lint_add_compiler_plugin ${CMAKE_SOURCE_DIR})
message(STATUS "NES_NAUTILUS_LINT: the Nautilus checks run in every C++ compilation (compiler plugin ${NAUTILUS_COMPILER_PLUGIN})")
