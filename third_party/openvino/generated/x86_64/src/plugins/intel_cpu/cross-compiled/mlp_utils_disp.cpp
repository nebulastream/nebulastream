
//
// Auto generated file by CMake macros cross_compiled_file()
// !! do not modify it !!!
//
#include "src/plugins/intel_cpu/src/nodes/kernels/x64/mlp_utils.hpp"
#include "openvino/runtime/system_conf.hpp"

namespace ov {
namespace Extensions {
namespace Cpu {
namespace AVX512F {
    void llm_mlp_transpose_epi32_16x16(void* dst, void* src, int stride); 
}
namespace ANY {
    void llm_mlp_transpose_epi32_16x16(void* dst, void* src, int stride); 
}
namespace XARCH {

void llm_mlp_transpose_epi32_16x16(void* dst, void* src, int stride) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::llm_mlp_transpose_epi32_16x16(dst, src, stride);
    }
    if (true) {
        return ANY::llm_mlp_transpose_epi32_16x16(dst, src, stride);
    }
}

}
namespace AVX512F {
    void llm_mlp_quantize_bf16_i8(ov::bfloat16* psrc,
                              int src_stride,
                              int8_t* pdst,
                              int dst_stride,
                              int rows,
                              int cols,
                              float* p_scales,
                              float* p_zp,
                              bool asym); 
}
namespace ANY {
    void llm_mlp_quantize_bf16_i8(ov::bfloat16* psrc,
                              int src_stride,
                              int8_t* pdst,
                              int dst_stride,
                              int rows,
                              int cols,
                              float* p_scales,
                              float* p_zp,
                              bool asym); 
}
namespace XARCH {

void llm_mlp_quantize_bf16_i8(ov::bfloat16* psrc,
                              int src_stride,
                              int8_t* pdst,
                              int dst_stride,
                              int rows,
                              int cols,
                              float* p_scales,
                              float* p_zp,
                              bool asym) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::llm_mlp_quantize_bf16_i8(psrc, src_stride, pdst, dst_stride, rows, cols, p_scales, p_zp, asym);
    }
    if (true) {
        return ANY::llm_mlp_quantize_bf16_i8(psrc, src_stride, pdst, dst_stride, rows, cols, p_scales, p_zp, asym);
    }
}

}
namespace AVX512F {
    void llm_mlp_quantize_f16_i8(ov::float16* psrc,
                             int src_stride,
                             int8_t* pdst,
                             int dst_stride,
                             int rows,
                             int cols,
                             float* p_scales,
                             float* p_zp,
                             bool asym); 
}
namespace ANY {
    void llm_mlp_quantize_f16_i8(ov::float16* psrc,
                             int src_stride,
                             int8_t* pdst,
                             int dst_stride,
                             int rows,
                             int cols,
                             float* p_scales,
                             float* p_zp,
                             bool asym); 
}
namespace XARCH {

void llm_mlp_quantize_f16_i8(ov::float16* psrc,
                             int src_stride,
                             int8_t* pdst,
                             int dst_stride,
                             int rows,
                             int cols,
                             float* p_scales,
                             float* p_zp,
                             bool asym) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::llm_mlp_quantize_f16_i8(psrc, src_stride, pdst, dst_stride, rows, cols, p_scales, p_zp, asym);
    }
    if (true) {
        return ANY::llm_mlp_quantize_f16_i8(psrc, src_stride, pdst, dst_stride, rows, cols, p_scales, p_zp, asym);
    }
}

}
namespace AVX512F {
    void llm_mlp_dequantize_i32_f32(int Batch,
                                int OC,
                                const int32_t* src,
                                int stride_src,
                                float* dst,
                                int stride_dst,
                                const float* p_src_scale_per_row,
                                const float* p_src_zp_per_row,
                                const float* p_wsum_per_oc,
                                const float* p_wscale_per_oc,
                                bool asym); 
}
namespace ANY {
    void llm_mlp_dequantize_i32_f32(int Batch,
                                int OC,
                                const int32_t* src,
                                int stride_src,
                                float* dst,
                                int stride_dst,
                                const float* p_src_scale_per_row,
                                const float* p_src_zp_per_row,
                                const float* p_wsum_per_oc,
                                const float* p_wscale_per_oc,
                                bool asym); 
}
namespace XARCH {

void llm_mlp_dequantize_i32_f32(int Batch,
                                int OC,
                                const int32_t* src,
                                int stride_src,
                                float* dst,
                                int stride_dst,
                                const float* p_src_scale_per_row,
                                const float* p_src_zp_per_row,
                                const float* p_wsum_per_oc,
                                const float* p_wscale_per_oc,
                                bool asym) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::llm_mlp_dequantize_i32_f32(Batch, OC, src, stride_src, dst, stride_dst, p_src_scale_per_row, p_src_zp_per_row, p_wsum_per_oc, p_wscale_per_oc, asym);
    }
    if (true) {
        return ANY::llm_mlp_dequantize_i32_f32(Batch, OC, src, stride_src, dst, stride_dst, p_src_scale_per_row, p_src_zp_per_row, p_wsum_per_oc, p_wscale_per_oc, asym);
    }
}

}
}  // namespace ov
}  // namespace Extensions
}  // namespace Cpu
