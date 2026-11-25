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

#include <NumpyKernels.hpp>

#include <algorithm>
#include <cmath>
#include <complex>
#include <cstddef>
#include <cstdint>

namespace
{
template <typename T, typename F>
void unaryLoop(const T* in, const size_t is, T* out, const size_t os, const size_t n, F f)
{
    const auto* src = reinterpret_cast<const char*>(in);
    auto* dst = reinterpret_cast<char*>(out);
    for (size_t i = 0; i < n; ++i)
    {
        *reinterpret_cast<T*>(dst + (i * os)) = f(*reinterpret_cast<const T*>(src + (i * is)));
    }
}

template <typename T, typename F>
void binaryLoop(const T* in1, const size_t is1, const T* in2, const size_t is2, T* out, const size_t os, const size_t n, F f)
{
    const auto* src1 = reinterpret_cast<const char*>(in1);
    const auto* src2 = reinterpret_cast<const char*>(in2);
    auto* dst = reinterpret_cast<char*>(out);
    for (size_t i = 0; i < n; ++i)
    {
        *reinterpret_cast<T*>(dst + (i * os))
            = f(*reinterpret_cast<const T*>(src1 + (i * is1)), *reinterpret_cast<const T*>(src2 + (i * is2)));
    }
}

template <typename T>
void sortFloats(T* data, const int64_t n)
{
    std::sort(data, data + n, [](const T a, const T b) { return a < b || (std::isnan(b) && !std::isnan(a)); });
}
}

/// NOLINTBEGIN(cppcoreguidelines-macro-usage)
#define NES_NUMPY_UNARY(NAME) \
    extern "C" void cnp_##NAME##_float32(const float* in, size_t is, float* out, size_t os, size_t n) \
    { \
        unaryLoop(in, is, out, os, n, [](float x) { return ::NAME##f(x); }); \
    } \
    extern "C" void cnp_##NAME##_float64(const double* in, size_t is, double* out, size_t os, size_t n) \
    { \
        unaryLoop(in, is, out, os, n, [](double x) { return ::NAME(x); }); \
    }

#define NES_NUMPY_BINARY(NAME) \
    extern "C" void cnp_##NAME##_float32(const float* in1, size_t is1, const float* in2, size_t is2, float* out, size_t os, size_t n) \
    { \
        binaryLoop(in1, is1, in2, is2, out, os, n, [](float x, float y) { return ::NAME##f(x, y); }); \
    } \
    extern "C" void cnp_##NAME##_float64( \
        const double* in1, size_t is1, const double* in2, size_t is2, double* out, size_t os, size_t n) \
    { \
        binaryLoop(in1, is1, in2, is2, out, os, n, [](double x, double y) { return ::NAME(x, y); }); \
    }

#define NES_NUMPY_COMPLEX(NAME, FUNCTION) \
    extern "C" void cnp_##NAME##f(float r, float i, float* z) \
    { \
        const auto y = std::FUNCTION(std::complex<float>(r, i)); \
        z[0] = y.real(); \
        z[1] = y.imag(); \
    }

#define NES_NUMPY_SORT(TYPE) \
    extern "C" void cnp_sort_##TYPE(TYPE##_t* data, int64_t n) \
    { \
        std::sort(data, data + n); \
    }
NES_NUMPY_UNARY(acos)
NES_NUMPY_UNARY(acosh)
NES_NUMPY_UNARY(asin)
NES_NUMPY_UNARY(asinh)
NES_NUMPY_UNARY(atan)
NES_NUMPY_UNARY(atanh)
NES_NUMPY_UNARY(cos)
NES_NUMPY_UNARY(exp)
NES_NUMPY_UNARY(exp2)
NES_NUMPY_UNARY(expm1)
NES_NUMPY_UNARY(log)
NES_NUMPY_UNARY(log10)
NES_NUMPY_UNARY(log1p)
NES_NUMPY_UNARY(log2)
NES_NUMPY_UNARY(sin)
NES_NUMPY_UNARY(sinh)
NES_NUMPY_UNARY(tanh)
NES_NUMPY_BINARY(atan2)
NES_NUMPY_BINARY(hypot)
NES_NUMPY_COMPLEX(cacos, acos)
NES_NUMPY_COMPLEX(cacosh, acosh)
NES_NUMPY_COMPLEX(casin, asin)
NES_NUMPY_COMPLEX(casinh, asinh)
NES_NUMPY_COMPLEX(catan, atan)
NES_NUMPY_COMPLEX(catanh, atanh)
NES_NUMPY_COMPLEX(ccos, cos)
NES_NUMPY_COMPLEX(ccosh, cosh)
NES_NUMPY_COMPLEX(cexp, exp)
NES_NUMPY_COMPLEX(clog, log)
NES_NUMPY_COMPLEX(csin, sin)
NES_NUMPY_COMPLEX(csinh, sinh)
NES_NUMPY_COMPLEX(csqrt, sqrt)
NES_NUMPY_COMPLEX(ctan, tan)
NES_NUMPY_COMPLEX(ctanh, tanh)
NES_NUMPY_SORT(int16)
NES_NUMPY_SORT(uint16)
NES_NUMPY_SORT(int32)
NES_NUMPY_SORT(uint32)
NES_NUMPY_SORT(int64)
NES_NUMPY_SORT(uint64)
/// NOLINTEND(cppcoreguidelines-macro-usage)

extern "C" void cnp_sort_uint128(NesUint128* data, int64_t n)
{
    std::sort(data, data + n, [](const NesUint128& a, const NesUint128& b) { return a.hi < b.hi || (a.hi == b.hi && a.lo < b.lo); });
}

extern "C" void cnp_sort_float32(float* data, int64_t n)
{
    sortFloats(data, n);
}

extern "C" void cnp_sort_float64(double* data, int64_t n)
{
    sortFloats(data, n);
}
