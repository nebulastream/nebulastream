# /// script
# requires-python = "==3.12.*"
# dependencies = ["onnxruntime-gpu[cuda,cudnn]==1.22.0", "tensorrt-cu12-libs==10.9.0.34", "numpy", "cuda-python>=12,<13"]
# ///
# Milestone M5: do TensorRT sessions in one process slow down each other's kernel launches?
# Each thread owns one det2 session (TensorRT FP16, its own stream, GPU = thread mod GPUS) and runs CALLS asynchronous calls
# (disable_synchronize_execution_providers, outputs on the GPU), waiting for the stream after each call. Prints the median
# time until Run returns (the host time of the launches) and until the stream is done, per thread count.
# M5_MODEL=det2grid runs a det2 from m5_det2_grid.py (inputs gh, gw instead of the shape tensor hw).
# M5_MODEL=mapper runs the mapper (FP32, 24 boxes) of DIR/mapper.onnx instead of DIR/det2.onnx.
# M5_VARY=1 changes the input shape at every call, as in the pipeline: det2 cycles hw through neighbouring sizes, the mapper
# cycles its box count (not with M5_CUDA_GRAPH).
# M5_IDLE_SESSIONS=N creates N more sessions on each GPU that stay idle (each with its own stream, as NES's pool has them).
# M5_ONE_THREAD=1 drives all sessions from one thread, as NES's asynchronous source does: it launches on each session in turn
# (switching the GPU), then waits for all of them.
# M5_DEVICE_LOCK=1 lets one thread at a time call Run per GPU (a mutex per GPU around the asynchronous Run, which only launches).
# M5_CUDA_GRAPH=1 enables trt_cuda_graph_enable: the inputs then stay in fixed GPU buffers, and Run replays a captured graph.
# Usage: m5_launch_contention.py MODEL_DIR CACHE "1,3,6,9" [GPUS] [CALLS]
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
device_lock = os.environ.get("M5_DEVICE_LOCK", "0") == "1"
poll = os.environ.get("M5_POLL", "0") == "1"
vary = os.environ.get("M5_VARY", "0") == "1"  # wait for the stream by polling with sleeps (no spinning CPU in the counts)
locks = [threading.Lock() for _ in range(gpus)]
mapper = os.environ.get("M5_MODEL", "det2") == "mapper"
grid = os.environ.get("M5_MODEL", "det2") == "det2grid"
model_file = "mapper.onnx" if mapper else "det2.onnx"
profiles = open(os.path.join(directory, model_file + ".trt-profiles")).read().split()
rng = np.random.default_rng(0)
frame = rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
if mapper:
    corners = rng.uniform(0, 600, (1, 24, 2)).astype(np.float32)
    feeds = {"boxes": np.concatenate([corners, corners + 20], axis=-1), "frame": frame, "helmet_size": np.array([[0.02]], np.float32)}
    host_inputs = set()
elif grid:
    feeds = {"frame": frame, "gh": np.zeros(1600 // 64, np.uint8), "gw": np.zeros(2880 // 64, np.uint8)}
    host_inputs = set()
else:
    feeds = {"frame": frame, "hw": np.array([1600, 2880], np.int32)}
    host_inputs = {"hw"}  # a shape tensor: its values are read on the host


def make(index):
    device = index % gpus
    rt.cudaSetDevice(device)
    _, stream = rt.cudaStreamCreateWithFlags(1)
    trt = {"device_id": str(device), "trt_engine_cache_enable": "True", "trt_engine_cache_path": cache,
           "trt_timing_cache_enable": "True", "trt_timing_cache_path": cache, "trt_fp16_enable": "False" if mapper else "True",
           "trt_max_workspace_size": str(8 << 30), "trt_profile_min_shapes": profiles[0], "trt_profile_opt_shapes": profiles[1],
           "trt_profile_max_shapes": profiles[2], "user_compute_stream": str(int(stream)),
           "trt_cuda_graph_enable": "True" if graph else "False"}
    cuda = {"device_id": str(device), "user_compute_stream": str(int(stream))}
    session = ort.InferenceSession(os.path.join(directory, model_file),
                                   providers=[("TensorrtExecutionProvider", trt), ("CUDAExecutionProvider", cuda)])
    binding = session.io_binding()
    if graph:
        # A captured graph reads its inputs from the addresses of the capture: fixed GPU buffers (hw is a shape tensor: host).
        inputs = {}
        for key, value in feeds.items():
            if key in host_inputs:
                binding.bind_cpu_input(key, value)
            else:
                inputs[key] = ort.OrtValue.ortvalue_from_numpy(value, "cuda", device)
                binding.bind_ortvalue_input(key, inputs[key])
        outputs = {o.name: None for o in session.get_outputs()}
        probe = session.run(None, feeds)  # shapes of the outputs
        for name, value in zip(outputs, probe):
            outputs[name] = ort.OrtValue.ortvalue_from_shape_and_type(value.shape, value.dtype, "cuda", device)
            binding.bind_ortvalue_output(name, outputs[name])
        state = (inputs, outputs)
    else:
        for key, value in feeds.items():
            binding.bind_cpu_input(key, value)
        for o in session.get_outputs():
            binding.bind_output(o.name, "cuda", device)
        state = None
    options = ort.RunOptions(); options.add_run_config_entry("disable_synchronize_execution_providers", "1")
    for _ in range(3):  # engine load, capture, warm-up
        session.run_with_iobinding(binding, options); rt.cudaStreamSynchronize(stream)
    variants = []
    if vary and not graph:
        # One binding per input shape, bound once, so that a call only switches bindings.
        shapes = [{"gh": np.zeros(hw[0] // 64, np.uint8), "gw": np.zeros(hw[1] // 64, np.uint8)} if grid else {"hw": np.array(hw, np.int32)} for hw in ((1600, 2880), (1664, 2944), (1536, 2752), (1600, 2880), (1664, 2944))] if not mapper \
            else [{"boxes": np.concatenate([c, c + 20], axis=-1)} for c in (rng.uniform(0, 600, (1, k, 2)).astype(np.float32) for k in (24, 20, 27, 22, 25))]
        for change in shapes:
            variant = session.io_binding()
            for key, value in {**feeds, **change}.items():
                variant.bind_cpu_input(key, value)
            for o in session.get_outputs():
                variant.bind_output(o.name, "cuda", device)
            session.run_with_iobinding(variant, options); rt.cudaStreamSynchronize(stream)
            variants.append(variant)
    return session, binding, options, stream, device, state, variants


idle = [make(i) for i in range(int(os.environ.get("M5_IDLE_SESSIONS", "0")) * gpus)]
for count in counts:
    sessions = [make(i) for i in range(count)]
    host = [[] for _ in range(count)]; total = [[] for _ in range(count)]
    barrier = threading.Barrier(count)

    def work(index):
        session, binding, options, stream, device, _, variants = sessions[index]
        rt.cudaSetDevice(device)
        barrier.wait()
        for call in range(calls):
            if variants:
                binding = variants[call % len(variants)]
            t0 = time.perf_counter()
            if device_lock:
                with locks[device]:
                    session.run_with_iobinding(binding, options)
            else:
                session.run_with_iobinding(binding, options)
            t1 = time.perf_counter()
            if poll:
                while rt.cudaStreamQuery(stream)[0] == rt.cudaError_t.cudaErrorNotReady:
                    time.sleep(0.0005)
            else:
                rt.cudaStreamSynchronize(stream)
            t2 = time.perf_counter()
            host[index].append(t1 - t0); total[index].append(t2 - t0)

    def one_thread():
        for _ in range(calls):
            starts = []
            for index, (session, binding, options, stream, device, _, variants) in enumerate(sessions):
                rt.cudaSetDevice(device)
                t0 = time.perf_counter(); session.run_with_iobinding(binding, options); host[index].append(time.perf_counter() - t0)
                starts.append(t0)
            for index, (session, binding, options, stream, device, _, variants) in enumerate(sessions):
                rt.cudaStreamSynchronize(stream); total[index].append(time.perf_counter() - starts[index])

    start = time.perf_counter()
    threads = [threading.Thread(target=one_thread)] if os.environ.get("M5_ONE_THREAD", "0") == "1" else \
        [threading.Thread(target=work, args=(i,)) for i in range(count)]
    for t in threads: t.start()
    for t in threads: t.join()
    wall = time.perf_counter() - start
    h = np.median([x for xs in host for x in xs[5:]]) * 1e3; d = np.median([x for xs in total for x in xs[5:]]) * 1e3
    print(f"result,model={model_file},one_thread={os.environ.get('M5_ONE_THREAD', '0')},graph={int(graph)},lock={int(device_lock)},vary={int(vary)},idle={len(idle) // gpus},threads={count},gpus={gpus},run_ms={h:.2f},done_ms={d:.2f},calls_per_s={count * calls / wall:.1f}", flush=True)
    del sessions
