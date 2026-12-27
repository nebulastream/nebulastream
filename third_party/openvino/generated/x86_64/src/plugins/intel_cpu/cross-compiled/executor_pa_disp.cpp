
//
// Auto generated file by CMake macros cross_compiled_file()
// !! do not modify it !!!
//
#include "src/plugins/intel_cpu/src/nodes/kernels/scaled_attn/executor_pa.hpp"
#include "openvino/runtime/system_conf.hpp"

namespace ov {
namespace Extensions {
namespace Cpu {
namespace AVX512F {
    std::shared_ptr<PagedAttentionExecutor> make_pa_executor(ov::element::Type data_type,
                                                         ov::element::Type key_cache_type,
                                                         ov::element::Type value_cache_type,
                                                         const PagedAttnQuantParams& params); 
}
namespace AVX2 {
    std::shared_ptr<PagedAttentionExecutor> make_pa_executor(ov::element::Type data_type,
                                                         ov::element::Type key_cache_type,
                                                         ov::element::Type value_cache_type,
                                                         const PagedAttnQuantParams& params); 
}
namespace ANY {
    std::shared_ptr<PagedAttentionExecutor> make_pa_executor(ov::element::Type data_type,
                                                         ov::element::Type key_cache_type,
                                                         ov::element::Type value_cache_type,
                                                         const PagedAttnQuantParams& params); 
}
namespace XARCH {

std::shared_ptr<PagedAttentionExecutor> make_pa_executor(ov::element::Type data_type,
                                                         ov::element::Type key_cache_type,
                                                         ov::element::Type value_cache_type,
                                                         const PagedAttnQuantParams& params) {
    if (with_cpu_x86_avx512f()) {
        return AVX512F::make_pa_executor(data_type, key_cache_type, value_cache_type, params);
    }
    if (with_cpu_x86_avx2()) {
        return AVX2::make_pa_executor(data_type, key_cache_type, value_cache_type, params);
    }
    if (true) {
        return ANY::make_pa_executor(data_type, key_cache_type, value_cache_type, params);
    }
}

}
}  // namespace ov
}  // namespace Extensions
}  // namespace Cpu
