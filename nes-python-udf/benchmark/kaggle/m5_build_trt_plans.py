# /// script
# requires-python = "==3.12.*"
# dependencies = ["tensorrt-cu12==10.9.0.34"]
# ///
# Milestone M5: TensorRT engines for NES's direct TensorRT backend (NES_INFERENCE_TENSORRT=1). For each ONNX model, builds an engine
# with the optimization profile of <model>.trt-profiles (if it exists; "name:AxB,..." per line, min/opt/max) and writes it to
# <model>.plan. FP16 unless <model>.trt-fp32 exists. The ONNX Runtime engines are not used: ONNX Runtime optimizes the graph first
# and may give unsupported nodes to its CUDA provider, so TensorRT must take the whole model here.
# An existing plan stays unless M5_REBUILD=1.
# Usage: m5_build_trt_plans.py MODEL.onnx [MODEL.onnx ...]
import os, sys, time
import tensorrt as trt

logger = trt.Logger(trt.Logger.WARNING)
for path in sys.argv[1:]:
    if os.path.exists(path + ".plan") and os.environ.get("M5_REBUILD", "0") != "1":
        print(f"{path}.plan exists (M5_REBUILD=1 builds it again)", flush=True)
        continue
    start = time.time()
    builder = trt.Builder(logger)
    network = builder.create_network(0)
    parser = trt.OnnxParser(network, logger)
    if not parser.parse_from_file(os.path.realpath(path)):
        raise SystemExit(f"{path}: " + "; ".join(str(parser.get_error(i)) for i in range(parser.num_errors)))
    config = builder.create_builder_config()
    config.set_memory_pool_limit(trt.MemoryPoolType.WORKSPACE, 8 << 30)
    fp16 = not os.path.exists(path + ".trt-fp32")
    if fp16:
        config.set_flag(trt.BuilderFlag.FP16)
    profile_file = path + ".trt-profiles"
    inputs = [network.get_input(i) for i in range(network.num_inputs)]
    if os.path.exists(profile_file):
        lines = open(profile_file).read().split()
        profile = builder.create_optimization_profile()
        parsed = [dict((entry.split(":")[0], [int(x) for x in entry.split(":")[1].split("x")]) for entry in line.split(",")) for line in lines]
        for tensor in inputs:
            if tensor.name in parsed[0]:
                profile.set_shape(tensor.name, *(p[tensor.name] for p in parsed))
            elif -1 in tuple(tensor.shape):
                raise SystemExit(f"{path}: input {tensor.name} {tuple(tensor.shape)} is dynamic but not in {profile_file}")
        config.add_optimization_profile(profile)
    engine = builder.build_serialized_network(network, config)
    if engine is None:
        raise SystemExit(f"{path}: TensorRT could not build the engine")
    with open(path + ".plan", "wb") as file:
        file.write(engine)
    print(f"{path}.plan: {'FP16' if fp16 else 'FP32'}, inputs {[(t.name, tuple(t.shape), str(t.dtype)) for t in inputs]}, "
          f"outputs {[(network.get_output(i).name, tuple(network.get_output(i).shape)) for i in range(network.num_outputs)]}, "
          f"{engine.nbytes / 1e6:.0f} MB, {time.time() - start:.0f} s", flush=True)
