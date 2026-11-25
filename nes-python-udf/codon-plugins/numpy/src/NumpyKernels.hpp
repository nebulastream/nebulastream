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

#include <cstddef>
#include <cstdint>

/// The numpy kernels that Codon's numpy module calls (stdlib/numpy/util.codon, zmath.codon, sorting.codon), with the
/// signatures of Codon's runtime (codon/runtime/numpy). Codon's runtime computes them with Highway SIMD code. These are
/// the scalar libm versions that Codon's runtime also uses for the elements after the last full vector. Strides are in
/// bytes.

extern "C" void cnp_acos_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_acos_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_acosh_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_acosh_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_asin_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_asin_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_asinh_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_asinh_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_atan_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_atan_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_atanh_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_atanh_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_cos_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_cos_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_exp_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_exp_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_exp2_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_exp2_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_expm1_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_expm1_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_log_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_log_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_log10_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_log10_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_log1p_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_log1p_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_log2_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_log2_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_sin_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_sin_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_sinh_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_sinh_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_tanh_float32(const float* in, size_t is, float* out, size_t os, size_t n);
extern "C" void cnp_tanh_float64(const double* in, size_t is, double* out, size_t os, size_t n);
extern "C" void cnp_atan2_float32(const float* in1, size_t is1, const float* in2, size_t is2, float* out, size_t os, size_t n);
extern "C" void cnp_atan2_float64(const double* in1, size_t is1, const double* in2, size_t is2, double* out, size_t os, size_t n);
extern "C" void cnp_hypot_float32(const float* in1, size_t is1, const float* in2, size_t is2, float* out, size_t os, size_t n);
extern "C" void cnp_hypot_float64(const double* in1, size_t is1, const double* in2, size_t is2, double* out, size_t os, size_t n);

/// Complex functions of float32 parts: z[0] is the real part of the result, z[1] the imaginary part.
extern "C" void cnp_cacosf(float r, float i, float* z);
extern "C" void cnp_cacoshf(float r, float i, float* z);
extern "C" void cnp_casinf(float r, float i, float* z);
extern "C" void cnp_casinhf(float r, float i, float* z);
extern "C" void cnp_catanf(float r, float i, float* z);
extern "C" void cnp_catanhf(float r, float i, float* z);
extern "C" void cnp_ccosf(float r, float i, float* z);
extern "C" void cnp_ccoshf(float r, float i, float* z);
extern "C" void cnp_cexpf(float r, float i, float* z);
extern "C" void cnp_clogf(float r, float i, float* z);
extern "C" void cnp_csinf(float r, float i, float* z);
extern "C" void cnp_csinhf(float r, float i, float* z);
extern "C" void cnp_csqrtf(float r, float i, float* z);
extern "C" void cnp_ctanf(float r, float i, float* z);
extern "C" void cnp_ctanhf(float r, float i, float* z);

/// Sort ascending, in place. NaN values go to the end, as in numpy.
struct NesUint128 { uint64_t lo; uint64_t hi; };
extern "C" void cnp_sort_int16(int16_t* data, int64_t n);
extern "C" void cnp_sort_uint16(uint16_t* data, int64_t n);
extern "C" void cnp_sort_int32(int32_t* data, int64_t n);
extern "C" void cnp_sort_uint32(uint32_t* data, int64_t n);
extern "C" void cnp_sort_int64(int64_t* data, int64_t n);
extern "C" void cnp_sort_uint64(uint64_t* data, int64_t n);
extern "C" void cnp_sort_uint128(NesUint128* data, int64_t n);
extern "C" void cnp_sort_float32(float* data, int64_t n);
extern "C" void cnp_sort_float64(double* data, int64_t n);
