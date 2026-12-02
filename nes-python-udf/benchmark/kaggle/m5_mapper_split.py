# /// script
# dependencies = ["onnx", "numpy"]
# ///
# Milestone M5: the mapper in two models. The ensemble calls the mapper once per stage-2 detector, each time with the same frame and
# helmet size but other boxes. shared.onnx (frame, helmet_size) computes the tensors that do not depend on the boxes and have a
# convolution before them; head.onnx (frame, boxes, helmet_size and those tensors) computes the rest, also cheap box-free nodes.
# Writes OUT/shared.onnx, OUT/head.onnx, their .trt-profiles and .trt-fp32 (FP32, as the mapper), and OUT/border.txt.
# Usage: m5_mapper_split.py MAPPER.onnx OUT
import os, sys
import onnx
source, out = sys.argv[1:3]
os.makedirs(out, exist_ok=True)
model = onnx.shape_inference.infer_shapes(onnx.load(source)); graph = model.graph
inputs = [i.name for i in graph.input]
depends = {name: ({name}, False) for name in inputs}  # tensor -> (inputs it depends on, a convolution is before it)
border = []
for node in graph.node:
    known = [depends[x] for x in node.input if x in depends]
    names = set().union(*[n for n, _ in known]) if known else set()
    if "boxes" in names:
        border += [x for x in node.input if x in depends and depends[x][1] and "boxes" not in depends[x][0] and x not in border]
    result = (names, node.op_type == "Conv" and bool(names) or any(c for _, c in known))
    for o in node.output: depends[o] = result
box_free_outputs = [o.name for o in graph.output if "boxes" not in depends[o.name][0]]
shapes = {v.name: v for v in graph.value_info}
print("border:", [(b, [d.dim_value or d.dim_param for d in shapes[b].type.tensor_type.shape.dim], sorted(depends[b][0])) for b in border], "outputs without boxes:", box_free_outputs)
MAP = (128, 224)  # the map grid for a 720x1280 frame, which shape inference does not find for all tensors
for b in border:  # the batch is always 1; the unknown extents are the map's (shared.onnx's engine reports the same sizes)
    unknown = iter((1, *MAP))
    for d in shapes[b].type.tensor_type.shape.dim:
        if not d.dim_value: value = next(unknown); d.ClearField("dim_param"); d.dim_value = value
def extract(wanted_inputs, wanted_outputs):
    producer = {o: n for n in graph.node for o in n.output}; needed, stack, used = set(), list(wanted_outputs), set()
    while stack:
        t = stack.pop()
        if t in wanted_inputs: used.add(t); continue
        if t in producer and id(producer[t]) not in needed:
            needed.add(id(producer[t])); stack += list(producer[t].input)
    nodes = [n for n in graph.node if id(n) in needed]; tensors = {x for n in nodes for x in n.input}
    info = {**shapes, **{i.name: i for i in graph.input}, **{o.name: o for o in graph.output}}
    return onnx.helper.make_model(onnx.helper.make_graph(nodes, "mapper_part", [info[i] for i in wanted_inputs if i in used], [info[o] for o in wanted_outputs],
                                  [t for t in graph.initializer if t.name in tensors]), opset_imports=model.opset_import, ir_version=model.ir_version)
shared = extract(["frame", "helmet_size"], border)
head = extract(["frame", "boxes", "helmet_size", *border], [o.name for o in graph.output])
for name, part in (("shared", shared), ("head", head)):
    onnx.save(part, f"{out}/{name}.onnx"); open(f"{out}/{name}.onnx.trt-fp32", "w").close()
    print(name, "inputs", [i.name for i in part.graph.input], "outputs", [o.name for o in part.graph.output], "nodes", len(part.graph.node), "Conv", sum(n.op_type == "Conv" for n in part.graph.node))
open(f"{out}/head.onnx.trt-profiles", "w").write(open(source + ".trt-profiles").read())
open(f"{out}/border.txt", "w").write("\n".join(border))
