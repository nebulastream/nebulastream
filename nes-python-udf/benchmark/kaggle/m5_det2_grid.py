# /// script
# dependencies = ["onnx"]
# ///
# Milestone M5: det2 without a host shape tensor. det2 (export_det2_resize.py) takes hw (int32 [2]), a shape tensor whose values
# TensorRT needs on the host: on every run, TensorRT then allocates 512 bytes on the GPU and frees them with cuMemFree, which waits
# for all work on the GPU, also the kernels of other sessions. hw is a multiple of 64 (stage2_hw), so this script replaces the
# input hw by two inputs gh (uint8 [h / 64]) and gw (uint8 [w / 64]) whose lengths give hw = 64 * (len(gh), len(gw)); their
# values are not used. TensorRT then sees ordinary dynamic input shapes.
# Usage: m5_det2_grid.py IN_DIR OUT_DIR   (IN_DIR/det2.onnx -> OUT_DIR/det2.onnx and det2.onnx.trt-profiles)
import os, sys
import onnx
from onnx import TensorProto, helper

source, target = sys.argv[1], sys.argv[2]
model = onnx.load(os.path.join(source, "det2.onnx"))
graph = model.graph
hw = next(i for i in graph.input if i.name == "hw")
graph.input.remove(hw)
graph.input.extend([helper.make_tensor_value_info("gh", TensorProto.UINT8, ["gh"]),
                    helper.make_tensor_value_info("gw", TensorProto.UINT8, ["gw"])])
nodes = [
    helper.make_node("Shape", ["gh"], ["grid_gh_shape"]),
    helper.make_node("Shape", ["gw"], ["grid_gw_shape"]),
    helper.make_node("Concat", ["grid_gh_shape", "grid_gw_shape"], ["grid_cells"], axis=0),
    helper.make_node("Constant", [], ["grid_step"], value=helper.make_tensor("grid_step_value", TensorProto.INT64, [1], [64])),
    helper.make_node("Mul", ["grid_cells", "grid_step"], ["grid_hw64"]),
    helper.make_node("Cast", ["grid_hw64"], ["hw"], to=TensorProto.INT32),
]
for node in reversed(nodes):
    graph.node.insert(0, node)
os.makedirs(target, exist_ok=True)
onnx.save(model, os.path.join(target, "det2.onnx"))
profiles = [line.split(":")[1] for line in open(os.path.join(source, "det2.onnx.trt-profiles")).read().split()]
with open(os.path.join(target, "det2.onnx.trt-profiles"), "w") as file:
    for profile in profiles:
        h, w = (int(x) // 64 for x in profile.split("x"))
        file.write(f"gh:{h},gw:{w}\n")
print(open(os.path.join(target, "det2.onnx.trt-profiles")).read())
