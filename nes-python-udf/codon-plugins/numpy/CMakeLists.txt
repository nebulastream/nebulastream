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

# The numpy kernels of Codon's runtime (codon/runtime/numpy) that Codon's numpy module calls: element-wise math of float32
# and float64 arrays, complex math of complex64 values, and sorting. NES does not link Codon's runtime, so this plugin
# implements them with libm and std::sort (src/NumpyKernels.cpp).
add_codon_extension_plugin(nes-codon-numpy-plugin
    PLUGIN_NAME numpy
    ADDITIONAL_SOURCES src/NumpyKernels.cpp
    NATIVE_SYMBOLS
        cnp_acos_float32
        cnp_acos_float64
        cnp_acosh_float32
        cnp_acosh_float64
        cnp_asin_float32
        cnp_asin_float64
        cnp_asinh_float32
        cnp_asinh_float64
        cnp_atan2_float32
        cnp_atan2_float64
        cnp_atan_float32
        cnp_atan_float64
        cnp_atanh_float32
        cnp_atanh_float64
        cnp_cacosf
        cnp_cacoshf
        cnp_casinf
        cnp_casinhf
        cnp_catanf
        cnp_catanhf
        cnp_ccosf
        cnp_ccoshf
        cnp_cexpf
        cnp_clogf
        cnp_cos_float32
        cnp_cos_float64
        cnp_csinf
        cnp_csinhf
        cnp_csqrtf
        cnp_ctanf
        cnp_ctanhf
        cnp_exp2_float32
        cnp_exp2_float64
        cnp_exp_float32
        cnp_exp_float64
        cnp_expm1_float32
        cnp_expm1_float64
        cnp_hypot_float32
        cnp_hypot_float64
        cnp_log10_float32
        cnp_log10_float64
        cnp_log1p_float32
        cnp_log1p_float64
        cnp_log2_float32
        cnp_log2_float64
        cnp_log_float32
        cnp_log_float64
        cnp_sin_float32
        cnp_sin_float64
        cnp_sinh_float32
        cnp_sinh_float64
        cnp_sort_float32
        cnp_sort_float64
        cnp_sort_int16
        cnp_sort_int32
        cnp_sort_int64
        cnp_sort_uint128
        cnp_sort_uint16
        cnp_sort_uint32
        cnp_sort_uint64
        cnp_tanh_float32
        cnp_tanh_float64
    NATIVE_SYMBOL_HEADERS NumpyKernels.hpp)
target_include_directories(nes-codon-numpy-plugin PRIVATE src)
