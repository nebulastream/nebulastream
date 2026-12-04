
//
// Auto generated file by CMake macros cross_compiled_file()
// !! do not modify it !!!
//
#include "src/plugins/intel_cpu/src/nodes/kernels/scaled_attn/softmax.hpp"
#include "openvino/runtime/system_conf.hpp"

namespace ov {
namespace Extensions {
namespace Cpu {
namespace AVX512F {
    void attn_softmax(void* a,
                  void* a_dst,
                  float scale,
                  void* alibi,
                  void* attn_mask,
                  uint8_t* causal_mask,
                  bool select_nfltmax_at_0,
                  size_t len,
                  size_t total_size,
                  ov::element::Type precision,
                  ov::element::Type attn_mask_prec,
                  ov::element::Type dst_precision); 
}
namespace AVX2 {
    void attn_softmax(void* a,
                  void* a_dst,
                  float scale,
                  void* alibi,
                  void* attn_mask,
                  uint8_t* causal_mask,
                  bool select_nfltmax_at_0,
                  size_t len,
                  size_t total_size,
                  ov::element::Type precision,
                  ov::element::Type attn_mask_prec,
                  ov::element::Type dst_precision); 
}
namespace ANY {
    void attn_softmax(void* a,
                  void* a_dst,
                  float scale,
                  void* alibi,
                  void* attn_mask,
                  uint8_t* causal_mask,
                  bool select_nfltmax_at_0,
                  size_t len,
                  size_t total_size,
                  ov::element::Type precision,
                  ov::element::Type attn_mask_prec,
                  ov::element::Type dst_precision); 
}
namespace XARCH {

void attn_softmax(void* a,
                  void* a_dst,
                  float scale,
                  void* alibi,
                  void* attn_mask,
                  uint8_t* causal_mask,
                  bool select_nfltmax_at_0,
                  size_t len,
                  size_t total_size,
                  ov::element::Type precision,
                  ov::element::Type attn_mask_prec,
                  ov::element::Type dst_precision) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::attn_softmax(a, a_dst, scale, alibi, attn_mask, causal_mask, select_nfltmax_at_0, len, total_size, precision, attn_mask_prec, dst_precision);
    }
    if (with_cpu_x86_avx2()) {
        return AVX2::attn_softmax(a, a_dst, scale, alibi, attn_mask, causal_mask, select_nfltmax_at_0, len, total_size, precision, attn_mask_prec, dst_precision);
    }
    if (true) {
        return ANY::attn_softmax(a, a_dst, scale, alibi, attn_mask, causal_mask, select_nfltmax_at_0, len, total_size, precision, attn_mask_prec, dst_precision);
    }
}

}
}  // namespace ov
}  // namespace Extensions
}  // namespace Cpu
