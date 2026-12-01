# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy", "cuda-python>=12,<13"]
# ///
# Milestone M5: can one TensorRT session keep one CUDA graph per box count of the mapper (run option gpu_graph_id), and do the
# replays give the outputs of a run without graphs? M5_SESSION_PER_COUNT=1 gives each box count a session of its own instead,
# M5_PLAIN_FIRST=1 runs it once with host inputs before the bound runs (M5_SKIP_ID=1: with gpu_graph_id -1). Each box count gets fixed GPU buffers for its inputs and outputs; a call
# copies its inputs into them and replays the graph of its count.
# Usage: m5_mapper_graphs.py MODEL_DIR CACHE
import ctypes, os, sys, time
import numpy as np
import tensorrt_libs
for lib in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), lib), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort
ort.preload_dlls(); ort.set_default_logger_severity(3)

directory, cache = sys.argv[1], sys.argv[2]
profiles = open(os.path.join(directory, "mapper.onnx.trt-profiles")).read().split()


def session(graph):
    trt = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
           "trt_timing_cache_path": cache, "trt_fp16_enable": "False", "trt_profile_min_shapes": profiles[0],
           "trt_profile_opt_shapes": profiles[1], "trt_profile_max_shapes": profiles[2],
           "trt_cuda_graph_enable": "True" if graph else "False"}
    return ort.InferenceSession(os.path.join(directory, "mapper.onnx"), providers=[("TensorrtExecutionProvider", trt), "CUDAExecutionProvider"])


plain = session(False)
per_count = os.environ.get("M5_SESSION_PER_COUNT", "0") == "1"
shared = None if per_count else session(True)
rng = np.random.default_rng(1)
frames = [rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8) for _ in range(3)]
buffers = {}  # box count -> (binding, inputs, outputs)
worst, replay = 0.0, []
for step, k in enumerate([24, 20, 24, 31, 20, 7, 24, 31, 7, 20] * 3):
    corners = rng.uniform(0, 600, (1, k, 2)).astype(np.float32)
    feeds = {"boxes": np.concatenate([corners, corners + rng.uniform(10, 30, (1, k, 2)).astype(np.float32)], axis=-1),
             "frame": frames[step % 3], "helmet_size": rng.uniform(0.01, 0.03, (1, 1)).astype(np.float32)}
    reference = plain.run(None, feeds)
    if k not in buffers:
        graphs = session(True) if per_count else shared
        binding = graphs.io_binding()
        inputs = {name: ort.OrtValue.ortvalue_from_numpy(value, "cuda", 0) for name, value in feeds.items()}
        outputs = [ort.OrtValue.ortvalue_from_shape_and_type(r.shape, r.dtype, "cuda", 0) for r in reference]
        for name, value in inputs.items():
            binding.bind_ortvalue_input(name, value)
        for o, value in zip(graphs.get_outputs(), outputs):
            binding.bind_ortvalue_output(o.name, value)
        if os.environ.get("M5_PLAIN_FIRST", "0") == "1":
            skip = ort.RunOptions()
            if os.environ.get("M5_SKIP_ID", "0") == "1":
                skip.add_run_config_entry("gpu_graph_id", "-1")  # no capture for this run
            graphs.run(None, feeds, skip)  # a regular run with host inputs before the bound runs (as NES does it)
        buffers[k] = (graphs, binding, inputs, outputs)
    graphs, binding, inputs, outputs = buffers[k]
    for name, value in feeds.items():
        inputs[name].update_inplace(value)
    options = ort.RunOptions(); options.add_run_config_entry("gpu_graph_id", str(k))
    t0 = time.perf_counter(); graphs.run_with_iobinding(binding, options); t1 = time.perf_counter()
    if step >= 10:
        replay.append(t1 - t0)
    got = [o.numpy() for o in outputs]
    diff = max(float(np.nanmax(np.abs(g.astype(np.float64) - r.astype(np.float64)))) if g.size else 0.0 for g, r in zip(got, reference))
    worst = max(worst, diff)
    print(f"step {step:2d} boxes {k:2d}: largest difference to the run without graphs {diff:.3e}", flush=True)
import subprocess; print(subprocess.run(["nvidia-smi", "--query-compute-apps=used_memory", "--format=csv,noheader"], capture_output=True, text=True).stdout.strip())
print(f"result,graphs={len(buffers)},largest_difference={worst:.3e},median_replay_ms={np.median(replay) * 1e3:.2f}")
