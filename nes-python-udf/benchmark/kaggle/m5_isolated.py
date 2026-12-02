# /// script
# requires-python = "==3.12.*"
# dependencies = ["tensorrt-cu12==10.9.0.34", "numpy", "cuda-python>=12,<13"]
# ///
# Milestone M5: the GPU time of each model of the ensemble alone on one GPU, with the engines that NES runs (<model>.onnx.plan).
# STREAMS execution contexts run on streams of their own, with calls queued ahead, so the GPU never waits for the host. Inputs stay on the GPU.
# Prints milliseconds of GPU per call (time / calls) and the mean power and clock during the run.
# Usage: uv run m5_isolated.py M5_DIR [STREAMS,...] [SECONDS]
import os, subprocess, sys, time
import numpy as np, tensorrt as trt
from cuda.bindings import runtime as rt
root = sys.argv[1]; streams = [int(x) for x in (sys.argv[2] if len(sys.argv) > 2 else "1,3").split(",")]; seconds = float(sys.argv[3]) if len(sys.argv) > 3 else 5
runtime = trt.Runtime(trt.Logger(trt.Logger.ERROR))
def ok(result): assert result[0] == rt.cudaError_t.cudaSuccess, result[0]; return result[1] if len(result) > 1 else None
rng = np.random.default_rng(0)
frame = rng.integers(0, 256, (1, 720, 1280, 3), dtype=np.uint8)
def det2(h, w): return {"frame": frame, "gh": np.zeros(h // 64, np.uint8), "gw": np.zeros(w // 64, np.uint8)}
def mapper(k): c = rng.uniform(0, 600, (1, k, 2)).astype(np.float32); return {"boxes": np.concatenate([c, c + 20], -1), "frame": frame, "helmet_size": np.array([[0.02]], np.float32)}
cases = [("det1", "onnx-m5/det1.onnx.plan", None)]
for size in ((1088, 1984), (1600, 2880), (2176, 3904)):
    cases += [(f"det2 {n[-1].upper()} {size[0]}x{size[1]}", f"onnx-det2-{n}-grid/det2.onnx.plan", det2(*size)) for n in ("v2s", "v2m", "v2l")]
cases += [(f"mapper {k} boxes", "onnx-m5/mapper.onnx.plan", mapper(k)) for k in (10, 20, 22, 30)]
ok(rt.cudaSetDevice(0)); loaded = {}
for name, plan, feeds in cases:
    if plan not in loaded: loaded.clear(); loaded[plan] = runtime.deserialize_cuda_engine(open(os.path.join(root, plan), "rb").read())
    engine = loaded[plan]
    for count in streams:
        slots = []
        for _ in range(count):
            context = engine.create_execution_context(); stream = ok(rt.cudaStreamCreate()); buffers = []
            tensors = [engine.get_tensor_name(i) for i in range(engine.num_io_tensors)]
            inputs = [t for t in tensors if engine.get_tensor_mode(t) == trt.TensorIOMode.INPUT]
            values = feeds if feeds else {inputs[0]: frame}
            for t in inputs:
                v = np.ascontiguousarray(values[t]); context.set_input_shape(t, v.shape); p = ok(rt.cudaMalloc(max(v.nbytes, 1)))
                ok(rt.cudaMemcpy(p, v.ctypes.data, v.nbytes, rt.cudaMemcpyKind.cudaMemcpyHostToDevice)); context.set_tensor_address(t, int(p)); buffers.append(p)
            for t in tensors:
                if t not in inputs:
                    n = int(np.prod(tuple(context.get_tensor_shape(t)))) * 8; p = ok(rt.cudaMalloc(max(n, 8))); context.set_tensor_address(t, int(p)); buffers.append(p)
            slots.append((context, stream, buffers))
        for _ in range(5):
            for c, s, _b in slots: assert c.execute_async_v3(int(s))
        for _, s, _b in slots: ok(rt.cudaStreamSynchronize(s))
        smi = subprocess.Popen(["nvidia-smi", "-i", "0", "--query-gpu=power.draw.instant,clocks.sm,utilization.gpu", "--format=csv,noheader,nounits", "-lms", "200"], stdout=subprocess.PIPE, text=True)
        start = time.perf_counter(); calls = 0; events = [[] for _ in slots]
        while time.perf_counter() - start < seconds:
            for index, (c, s, _b) in enumerate(slots):
                assert c.execute_async_v3(int(s)); e = ok(rt.cudaEventCreate()); ok(rt.cudaEventRecord(e, s)); events[index].append(e); calls += 1
                if len(events[index]) > 3: e = events[index].pop(0); ok(rt.cudaEventSynchronize(e)); ok(rt.cudaEventDestroy(e))
        for _, s, _b in slots: ok(rt.cudaStreamSynchronize(s))
        elapsed = time.perf_counter() - start; smi.terminate(); rows = [[float(x) for x in l.split(",")] for l in smi.stdout.read().strip().splitlines()]
        rows = np.array(rows[len(rows) // 4:]); print(f"result,{name},streams={count},gpu_ms_per_call={elapsed / calls * 1e3:.2f},power_w={rows[:, 0].mean():.0f},clock_mhz={rows[:, 1].mean():.0f},util={rows[:, 2].mean():.0f}", flush=True)
        for c, s, b in slots:
            for p in b: ok(rt.cudaFree(p))
            ok(rt.cudaStreamDestroy(s))
        del slots, context
