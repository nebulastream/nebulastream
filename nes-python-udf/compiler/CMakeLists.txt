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

include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)

# The Codon compiler of Inline Python UDFs. The UDF catalog runs it when a UDF is registered (UdfCompiler registry), so
# every binary with a UDF catalog links Codon; the worker runs it only for UDFs that do not come from the catalog.
add_library(nes-python-udf-compiler STATIC
        CodonCompileCache.cpp
        CodonCompileStats.cpp
        CodonModuleState.cpp
        CodonUdfCompiler.cpp
        NumbaUdfCompiler.cpp
        PythonUdfCompiler.cpp
        PythonUdfFilesystem.cpp)
target_include_directories(nes-python-udf-compiler PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(nes-python-udf-compiler PUBLIC nes-udf PRIVATE nes-codon-plugin codon::compiler)
add_dependencies(nes-python-udf-compiler nes-codon-blas-plugin nes-codon-opencv-plugin nes-codon-compat-plugin nes-codon-json-plugin
        nes-codon-re-plugin nes-codon-unicode-plugin nes-codon-numpy-plugin)
target_compile_definitions(nes-python-udf-compiler PRIVATE
        NES_CODON_BLAS_PLUGIN_PATH="$<TARGET_FILE:nes-codon-blas-plugin>"
        NES_CODON_OPENCV_PLUGIN_PATH="$<TARGET_FILE:nes-codon-opencv-plugin>"
        NES_CODON_COMPAT_PLUGIN_PATH="$<TARGET_FILE:nes-codon-compat-plugin>"
        NES_CODON_JSON_PLUGIN_PATH="$<TARGET_FILE:nes-codon-json-plugin>"
        NES_CODON_RE_PLUGIN_PATH="$<TARGET_FILE:nes-codon-re-plugin>"
        NES_CODON_UNICODE_PLUGIN_PATH="$<TARGET_FILE:nes-codon-unicode-plugin>"
        NES_CODON_NUMPY_PLUGIN_PATH="$<TARGET_FILE:nes-codon-numpy-plugin>"
        NES_NUMBA_COMPILE_SCRIPT="${CMAKE_CURRENT_SOURCE_DIR}/../numba/python/nes_numba_compile.py")

# Codon is built with the same RTTI mode as LLVM. Keep its filesystem adapter consistent because polymorphic
# shared_ptr objects cross this boundary.
# The build part of the Codon compile cache key (CodonCacheIdentity.hpp): a hash over the inputs of a compiled UDF that are
# fixed at build time. Rebuilding NES does not change it unless one of these files changes, so the cache survives rebuilds.
file(GLOB_RECURSE NES_CODON_CACHE_INPUTS CONFIGURE_DEPENDS
        ${CMAKE_CURRENT_SOURCE_DIR}/*.cpp ${CMAKE_CURRENT_SOURCE_DIR}/*.hpp
        ${CMAKE_CURRENT_SOURCE_DIR}/../codon-plugins/*.cpp ${CMAKE_CURRENT_SOURCE_DIR}/../codon-plugins/*.hpp
        ${CMAKE_CURRENT_SOURCE_DIR}/../codon-plugins/*.h ${CMAKE_CURRENT_SOURCE_DIR}/../codon-plugins/*.codon
        ${CMAKE_CURRENT_SOURCE_DIR}/../codon-plugins/*.py ${CMAKE_CURRENT_SOURCE_DIR}/../codon-sdk/*.cpp
        ${CMAKE_CURRENT_SOURCE_DIR}/../codon-sdk/*.hpp ${CMAKE_CURRENT_SOURCE_DIR}/../codon-sdk/*.h)
list(JOIN NES_CODON_CACHE_INPUTS "\n" NES_CODON_CACHE_INPUT_LINES)
set(NES_CODON_CACHE_LIST ${CMAKE_CURRENT_BINARY_DIR}/codon_cache_inputs.txt)
file(GENERATE OUTPUT ${NES_CODON_CACHE_LIST} CONTENT "${NES_CODON_CACHE_INPUT_LINES}\n$<TARGET_FILE:codon::compiler>\n")
add_custom_command(
        OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/CodonCacheIdentity.hpp
        COMMAND ${CMAKE_COMMAND} -DLIST_FILE=${NES_CODON_CACHE_LIST} -DOUTPUT=${CMAKE_CURRENT_BINARY_DIR}/CodonCacheIdentity.hpp
                -P ${CMAKE_CURRENT_SOURCE_DIR}/HashCodonCacheInputs.cmake
        DEPENDS ${NES_CODON_CACHE_INPUTS} $<TARGET_FILE:codon::compiler> ${NES_CODON_CACHE_LIST}
                ${CMAKE_CURRENT_SOURCE_DIR}/HashCodonCacheInputs.cmake
        COMMENT "Hashing the inputs of the Codon compile cache"
        VERBATIM)
target_sources(nes-python-udf-compiler PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/CodonCacheIdentity.hpp)
target_include_directories(nes-python-udf-compiler PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

if (NOT LLVM_ENABLE_RTTI)
    set_source_files_properties(PythonUdfFilesystem.cpp CodonModuleState.cpp PROPERTIES COMPILE_OPTIONS "-fno-rtti")
endif ()

link_plugin_library(nes-udf nes-python-udf-compiler)
add_registry_entry(UdfCompiler Codon)
add_registry_entry(UdfCompiler Numba)
