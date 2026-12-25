# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds the Nautilus clang-tidy checks twice:
#   libNautilusTidy.so        loaded by clang-tidy (`clang-tidy --load=...`); uses clang-tidy's own infrastructure
#   libNautilusClangPlugin.so loaded by clang during compilation (`-fplugin=...`); carries the clang-tidy plugin action
#
# This is a project of its own, built by nes-clang-tidy/CMakeLists.txt as an ExternalProject: the plugins are loaded into
# clang and clang-tidy, so they must be built like them (libstdc++, no sanitizers, no -march), not with NebulaStream's flags.
cmake_minimum_required(VERSION 3.24.0)
project(nes-nautilus-clang-tidy CXX)

set(CLANG_DEV_PREFIX "/usr/lib/llvm-22" CACHE PATH "Prefix of the clang development files of the clang that loads the plugins")
set(CLANG_DEV_INCLUDE_DIRS "${CLANG_DEV_PREFIX}/include" CACHE STRING "Include directories of the LLVM, clang and clang-tidy headers")
set(CLANG_RUNTIME_LIBRARY_DIR "${CLANG_DEV_PREFIX}/lib" CACHE PATH "Directory of libclang-cpp.so and libLLVM.so that clang loads")

foreach (required clang-tidy/ClangTidyCheck.h clang/AST/ASTContext.h llvm/ADT/DenseMap.h)
    find_path(found_${required} ${required} PATHS ${CLANG_DEV_INCLUDE_DIRS} NO_DEFAULT_PATH)
    if (NOT found_${required})
        message(FATAL_ERROR "${required} not found in ${CLANG_DEV_INCLUDE_DIRS}: install libclang-22-dev")
    endif ()
endforeach ()
foreach (archive clangTidy clangTidyUtils clangTidyPlugin)
    if (NOT EXISTS "${CLANG_DEV_PREFIX}/lib/lib${archive}.a")
        message(FATAL_ERROR "${CLANG_DEV_PREFIX}/lib/lib${archive}.a not found: install libclang-22-dev")
    endif ()
endforeach ()
file(GLOB CLANG_CPP_LIBRARY "${CLANG_RUNTIME_LIBRARY_DIR}/libclang-cpp.so.*")
file(GLOB LLVM_LIBRARY "${CLANG_RUNTIME_LIBRARY_DIR}/libLLVM.so.*")
list(GET CLANG_CPP_LIBRARY 0 CLANG_CPP_LIBRARY)
list(GET LLVM_LIBRARY 0 LLVM_LIBRARY)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

set(SOURCES
        src/NautilusTidyModule.cpp
        src/JumpOverTracedDestructorCheck.cpp
        src/LoopWithoutStaticIterationCheck.cpp
        src/TracedBranchReturnsCheck.cpp
        src/TracedBranchTailCollisionCheck.cpp)

function(nautilus_tidy_library NAME)
    add_library(${NAME} MODULE ${SOURCES})
    target_include_directories(${NAME} PRIVATE src)
    target_include_directories(${NAME} SYSTEM PRIVATE ${CLANG_DEV_INCLUDE_DIRS})
    # The flags LLVM is built with (llvm-config --cxxflags), without warnings: LLVM's headers are not warning-free
    target_compile_definitions(${NAME} PRIVATE _GNU_SOURCE __STDC_CONSTANT_MACROS __STDC_FORMAT_MACROS __STDC_LIMIT_MACROS)
    target_compile_options(${NAME} PRIVATE -fno-exceptions)
endfunction()

# For clang-tidy: the clang-tidy binary provides ClangTidyCheck and the module registry
nautilus_tidy_library(NautilusTidy)

# For clang: the plugin action of libclangTidyPlugin.a and the clang-tidy infrastructure it needs are linked in; clang
# itself provides libclang-cpp and libLLVM
nautilus_tidy_library(NautilusClangPlugin)
target_link_libraries(NautilusClangPlugin PRIVATE
        -Wl,--whole-archive ${CLANG_DEV_PREFIX}/lib/libclangTidyPlugin.a -Wl,--no-whole-archive
        ${CLANG_DEV_PREFIX}/lib/libclangTidy.a
        ${CLANG_DEV_PREFIX}/lib/libclangTidyUtils.a
        ${CLANG_CPP_LIBRARY}
        ${LLVM_LIBRARY})
target_link_options(NautilusClangPlugin PRIVATE -Wl,--no-undefined)
