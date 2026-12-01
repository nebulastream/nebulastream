# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy", "cuda-python>=12,<13"]
# ///
# Milestone M5: do TensorRT sessions in one process slow down each other's kernel launches?
# Each thread owns one det2 session (TensorRT FP16, its own stream, GPU = thread mod GPUS) and runs CALLS asynchronous calls
# (disable_synchronize_execution_providers, outputs on the GPU), waiting for the stream after each call. Prints the median
# time until Run returns (the host time of the launches) and until the stream is done, per thread count.
# M5_CUDA_GRAPH=1 enables trt_cuda_graph_enable: the inputs then stay in fixed GPU buffers, and Run replays a captured graph.
# Usage: m5_launch_contention.py DET2_DIR CACHE "1,3,6,9" [GPUS] [CALLS]
import ctypes, os, sys, threading, time
import numpy as np
import tensorrt_libs
for lib in ("libnvinfer.so.10", "libnvinfer_plugin.so.10", "libnvonnxparser.so.10"):
    ctypes.CDLL(os.path.join(os.path.dirname(tensorrt_libs.__file__), lib), mode=ctypes.RTLD_GLOBAL)
import onnxruntime as ort
ort.preload_dlls(); ort.set_default_logger_severity(3)
from cuda.bindings import runtime as rt

directory, cache, counts = sys.argv[1], sys.argv[2], [int(x) for x in sys.argv[3].split(",")]
gpus = int(sys.argv[4]) if len(sys.argv) > 4 else 3
calls = int(sys.argv[5]) if len(sys.argv) > 5 else 60
graph = os.environ.get("M5_CUDA_GRAPH", "0") == "1"
profiles = open(os.path.join(directory, "det2.onnx.trt-profiles")).read().split()
frame = np.random.default_rng(0).integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
hw = np.array([1600, 2880], np.int32)


def make(index):
    device = index % gpus
    rt.cudaSetDevice(device)
    _, stream = rt.cudaStreamCreateWithFlags(1)
    trt = {"device_id": str(device), "trt_engine_cache_enable": "True", "trt_engine_cache_path": cache,
           "trt_timing_cache_enable": "True", "trt_timing_cache_path": cache, "trt_fp16_enable": "True",
           "trt_max_workspace_size": str(8 << 30), "trt_profile_min_shapes": profiles[0], "trt_profile_opt_shapes": profiles[1],
           "trt_profile_max_shapes": profiles[2], "user_compute_stream": str(int(stream)),
           "trt_cuda_graph_enable": "True" if graph else "False"}
    cuda = {"device_id": str(device), "user_compute_stream": str(int(stream))}
    session = ort.InferenceSession(os.path.join(directory, "det2.onnx"),
                                   providers=[("TensorrtExecutionProvider", trt), ("CUDAExecutionProvider", cuda)])
    binding = session.io_binding()
    if graph:
        # A captured graph reads its inputs from the addresses of the capture: fixed GPU buffers (hw is a shape tensor: host).
        inputs = ort.OrtValue.ortvalue_from_numpy(frame, "cuda", device)
        binding.bind_ortvalue_input("frame", inputs)
        binding.bind_cpu_input("hw", hw)
        outputs = {o.name: None for o in session.get_outputs()}
        session.run_with_iobinding(binding)  # shapes of the outputs
        for name, value in zip(outputs, binding.get_outputs()):
            outputs[name] = ort.OrtValue.ortvalue_from_shape_and_type(value.shape(), np.float32 if value.data_type() == "tensor(float)" else np.float16, "cuda", device)
            binding.bind_ortvalue_output(name, outputs[name])
        state = (inputs, outputs)
    else:
        binding.bind_cpu_input("frame", frame); binding.bind_cpu_input("hw", hw)
        for o in session.get_outputs():
            binding.bind_output(o.name, "cuda", device)
        state = None
    options = ort.RunOptions(); options.add_run_config_entry("disable_synchronize_execution_providers", "1")
    for _ in range(3):  # engine load, capture, warm-up
        session.run_with_iobinding(binding, options); rt.cudaStreamSynchronize(stream)
    return session, binding, options, stream, device, state


for count in counts:
    sessions = [make(i) for i in range(count)]
    host = [[] for _ in range(count)]; total = [[] for _ in range(count)]
    barrier = threading.Barrier(count)

    def work(index):
        session, binding, options, stream, device, _ = sessions[index]
        rt.cudaSetDevice(device)
        barrier.wait()
        for _ in range(calls):
            t0 = time.perf_counter(); session.run_with_iobinding(binding, options); t1 = time.perf_counter()
            rt.cudaStreamSynchronize(stream); t2 = time.perf_counter()
            host[index].append(t1 - t0); total[index].append(t2 - t0)

    start = time.perf_counter()
    threads = [threading.Thread(target=work, args=(i,)) for i in range(count)]
    for t in threads: t.start()
    for t in threads: t.join()
    wall = time.perf_counter() - start
    h = np.median([x for xs in host for x in xs[5:]]) * 1e3; d = np.median([x for xs in total for x in xs[5:]]) * 1e3
    print(f"result,graph={int(graph)},threads={count},gpus={gpus},run_ms={h:.2f},done_ms={d:.2f},calls_per_s={count * calls / wall:.1f}", flush=True)
    del sessions
