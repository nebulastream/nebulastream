# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy"]
# ///
# Milestone M5: does det2 with gh, gw (m5_det2_grid.py) give the outputs of det2 with hw? TensorRT FP16, both with the engine
# caches of the speed measurements, on random frames at several sizes, both against the original in FP32 (CUDA provider).
# Usage: check_m5_det2_grid.py HW_DIR HW_CACHE GRID_DIR GRID_CACHE
import ctypes, os, sys
import numpy as np
import tensorrt_libs
for lib in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), lib), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort
ort.preload_dlls(); ort.set_default_logger_severity(3)


def session(directory, cache):
    p = open(os.path.join(directory, "det2.onnx.trt-profiles")).read().split()
    trt = {"trt_engine_cache_enable": "True", "trt_engine_cache_path": cache, "trt_timing_cache_enable": "True",
           "trt_timing_cache_path": cache, "trt_fp16_enable": "True", "trt_max_workspace_size": str(8 << 30),
           "trt_profile_min_shapes": p[0], "trt_profile_opt_shapes": p[1], "trt_profile_max_shapes": p[2]}
    return ort.InferenceSession(os.path.join(directory, "det2.onnx"), providers=[("TensorrtExecutionProvider", trt), "CUDAExecutionProvider"])


plain, grid = session(sys.argv[1], sys.argv[2]), session(sys.argv[3], sys.argv[4])
reference = ort.InferenceSession(os.path.join(sys.argv[1], "det2.onnx"), providers=["CUDAExecutionProvider"])  # FP32
rng = np.random.default_rng(3)
for h, w in [(1600, 2880), (768, 1408), (1664, 2944), (1152, 2048)]:
    frame = rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
    a = plain.run(None, {"frame": frame, "hw": np.array([h, w], np.int32)})
    b = grid.run(None, {"frame": frame, "gh": np.zeros(h // 64, np.uint8), "gw": np.zeros(w // 64, np.uint8)})
    r = reference.run(None, {"frame": frame, "hw": np.array([h, w], np.int32)})
    diff = lambda u, v: max(float(np.abs(x.astype(np.float64) - y.astype(np.float64)).max()) for x, y in zip(u, v))  # noqa: E731
    print(f"{h}x{w}: shapes equal {[x.shape for x in a] == [x.shape for x in b]}; largest difference hw-TRT vs grid-TRT "
          f"{diff(a, b):.3f}, hw-TRT vs FP32 {diff(a, r):.3f}, grid-TRT vs FP32 {diff(b, r):.3f}; largest |value| {max(float(np.abs(x).max()) for x in r):.1f}")
