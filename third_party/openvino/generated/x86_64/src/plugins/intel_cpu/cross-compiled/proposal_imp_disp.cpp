
//
// Auto generated file by CMake macros cross_compiled_file()
// !! do not modify it !!!
//
#include "src/plugins/intel_cpu/src/nodes/proposal_imp.hpp"
#include "openvino/runtime/system_conf.hpp"

namespace ov {
namespace Extensions {
namespace Cpu {
namespace AVX2 {
    void proposal_exec(const float* input0,
                   const float* input1,
                   std::vector<size_t> dims0,
                   std::array<float, 4> img_info,
                   const float* anchors,
                   int* roi_indices,
                   float* output0,
                   float* output1,
                   proposal_conf& conf); 
}
namespace ANY {
    void proposal_exec(const float* input0,
                   const float* input1,
                   std::vector<size_t> dims0,
                   std::array<float, 4> img_info,
                   const float* anchors,
                   int* roi_indices,
                   float* output0,
                   float* output1,
                   proposal_conf& conf); 
}
namespace XARCH {

void proposal_exec(const float* input0,
                   const float* input1,
                   std::vector<size_t> dims0,
                   std::array<float, 4> img_info,
                   const float* anchors,
                   int* roi_indices,
                   float* output0,
                   float* output1,
                   proposal_conf& conf) {
    if (with_cpu_x86_avx2()) {
        return AVX2::proposal_exec(input0, input1, dims0, img_info, anchors, roi_indices, output0, output1, conf);
    }
    if (true) {
        return ANY::proposal_exec(input0, input1, dims0, img_info, anchors, roi_indices, output0, output1, conf);
    }
}

}
}  // namespace ov
}  // namespace Extensions
}  // namespace Cpu
