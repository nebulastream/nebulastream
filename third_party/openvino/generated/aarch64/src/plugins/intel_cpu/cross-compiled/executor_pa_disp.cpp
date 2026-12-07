
//
// Auto generated file by CMake macros cross_compiled_file()
// !! do not modify it !!!
//
#include "src/plugins/intel_cpu/src/nodes/kernels/scaled_attn/executor_pa.hpp"
#include "openvino/runtime/system_conf.hpp"

namespace ov {
namespace Extensions {
namespace Cpu {
namespace SVE {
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
    if (with_cpu_sve()) {
        return SVE::make_pa_executor(data_type, key_cache_type, value_cache_type, params);
    }
    if (true) {
        return ANY::make_pa_executor(data_type, key_cache_type, value_cache_type, params);
    }
}

}
}  // namespace ov
}  // namespace Extensions
}  // namespace Cpu
