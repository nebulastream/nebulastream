# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Python UDFs: catalog UDFs (CREATE FUNCTION ... EXECUTION <mode>) that Codon compiles into
# the query pipeline or the CPython bridge interprets. Only part of the build with NES_ENABLE_PYTHON_UDFS; the generic
# UDF support (catalog, C-ABI runtime, UDF logical and physical functions) lives in nes-udf and the operator components.
find_package(codon-compiler CONFIG REQUIRED)
find_package(Python3 COMPONENTS Development.Embed QUIET)

add_subdirectory(codon-sdk)
add_subdirectory(codon-plugins/blas)
add_subdirectory(codon-plugins/opencv)
add_subdirectory(codon-plugins/compat)
add_subdirectory(codon-plugins/json)
add_subdirectory(codon-plugins/re)
add_subdirectory(codon-plugins/unicode)
add_subdirectory(codon-plugins/numpy)
add_subdirectory(bridges)
add_subdirectory(compiler)
add_subdirectory(numba/runtime)
add_subdirectory(functions)
add_subdirectory(process)
add_subdirectory(benchmark/runner)
