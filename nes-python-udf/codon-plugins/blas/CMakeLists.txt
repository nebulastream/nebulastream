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
find_package(OpenBLAS CONFIG REQUIRED)

add_codon_extension_plugin(nes-codon-blas-plugin
    PLUGIN_NAME blas
    NATIVE_SYMBOLS
        cblas_ccopy
        cblas_cdotc_sub
        cblas_cdotu_sub
        cblas_cgemm
        cblas_cgemv
        cblas_csyrk
        cblas_dcopy
        cblas_ddot
        cblas_dgemm
        cblas_dgemv
        cblas_dsyrk
        cblas_scopy
        cblas_sdot
        cblas_sgemm
        cblas_sgemv
        cblas_ssyrk
        cblas_zcopy
        cblas_zdotc_sub
        cblas_zdotu_sub
        cblas_zgemm
        cblas_zgemv
        cblas_zsyrk
    NATIVE_SYMBOL_HEADERS cblas.h
    LINK_LIBRARIES OpenBLAS::OpenBLAS)
