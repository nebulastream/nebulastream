# /// script
# requires-python = "==3.12.*"
# dependencies = ["tensorrt-cu12==10.9.0.34", "numpy", "cuda-python>=12,<13"]
# ///
# Milestone M5: the split mapper (m5_mapper_split.py) against the full one, both as TensorRT engines (<model>.onnx.plan).
# 1. The outputs on the frames of eval_frames.npz with their labelled helmet boxes (frames without boxes are skipped).
# 2. The GPU time per frame on one GPU with the box count of the frames: three calls of the full mapper, and one call of the shared part
#    with three of the head, whose box-free inputs stay on the GPU. STREAMS frames are in flight, each on a stream of its own.
# Usage: uv run m5_mapper_split_check.py M5_DIR [STREAMS] [SECONDS]
import os, sys, time
import numpy as np, tensorrt as trt
from cuda.bindings import runtime as rt
root = sys.argv[1]; STREAMS = int(sys.argv[2]) if len(sys.argv) > 2 else 3; SECONDS = float(sys.argv[3]) if len(sys.argv) > 3 else 6
def ok(r): assert r[0] == rt.cudaError_t.cudaSuccess, r[0]; return r[1] if len(r) > 1 else None
ok(rt.cudaSetDevice(0)); runtime = trt.Runtime(trt.Logger(trt.Logger.ERROR))
engines = {n: runtime.deserialize_cuda_engine(open(os.path.join(root, p), "rb").read()) for n, p in
           (("full", "onnx-m5/mapper.onnx.plan"), ("shared", "onnx-mapper-split/shared.onnx.plan"), ("head", "onnx-mapper-split/head.onnx.plan"))}
DTYPE = {trt.DataType.FLOAT: np.float32, trt.DataType.UINT8: np.uint8, trt.DataType.INT32: np.int32}

class Call:
    """One execution context with GPU buffers for its tensors; `given` are buffers of other calls by tensor name."""
    def __init__(self, engine, boxes, given=None):
        self.engine, self.context, self.buffers, self.own = engine, engine.create_execution_context(), dict(given or {}), []
        names = [engine.get_tensor_name(i) for i in range(engine.num_io_tensors)]
        self.inputs = [n for n in names if engine.get_tensor_mode(n) == trt.TensorIOMode.INPUT]; self.outputs = [n for n in names if n not in self.inputs]
        for n in self.inputs: self.context.set_input_shape(n, (1, boxes, 4) if n == "boxes" else tuple(engine.get_tensor_shape(n)))
        for n in names:
            self.shape = tuple(self.context.get_tensor_shape(n)) if n in self.outputs else None
            if n not in self.buffers:
                shape = self.shape or ((1, boxes, 4) if n == "boxes" else tuple(engine.get_tensor_shape(n)))
                self.buffers[n] = ok(rt.cudaMalloc(max(int(np.prod(shape)) * 4, 4))); self.own.append(n)
            self.context.set_tensor_address(n, int(self.buffers[n]))
    def write(self, feeds):
        for n in self.inputs:
            if n in feeds: v = np.ascontiguousarray(feeds[n]); ok(rt.cudaMemcpy(self.buffers[n], v.ctypes.data, v.nbytes, rt.cudaMemcpyKind.cudaMemcpyHostToDevice))
    def read(self):
        out = {}
        for n in self.outputs:
            v = np.empty(tuple(self.context.get_tensor_shape(n)), DTYPE[self.engine.get_tensor_dtype(n)] if hasattr(self.engine, "get_tensor_dtype") else np.float32)
            ok(rt.cudaMemcpy(v.ctypes.data, self.buffers[n], v.nbytes, rt.cudaMemcpyKind.cudaMemcpyDeviceToHost)); out[n] = v
        return out
    def run(self, stream): assert self.context.execute_async_v3(int(stream))
    def free(self):
        for n in self.own: ok(rt.cudaFree(self.buffers[n]))

data = np.load(os.path.join(root, "eval_frames.npz")); counts = data["counts"]; starts = np.concatenate([[0], np.cumsum(counts)]); frames, boxes = data["frames"], data["boxes"]
def feeds(i):
    b = boxes[starts[i]:starts[i + 1]]; size = np.sqrt((b[:, 2] - b[:, 0]) * (b[:, 3] - b[:, 1])).mean() / np.sqrt(720 * 1280)
    return {"frame": frames[i:i + 1], "boxes": b[None].astype(np.float32), "helmet_size": np.array([[size]], np.float32)}
used = [i for i in range(len(counts)) if counts[i] >= 2]; stream = ok(rt.cudaStreamCreate())
largest = {}; scale = {}; nan = 0; identical = 0
for i in used:
    f = feeds(i); k = f["boxes"].shape[1]; full, shared = Call(engines["full"], k), Call(engines["shared"], k)
    head = Call(engines["head"], k, {n: shared.buffers[n] for n in shared.outputs}); full.write(f); shared.write(f); head.write(f)
    for c in (full, shared, head): c.run(stream); ok(rt.cudaStreamSynchronize(stream))
    a, b = full.read(), head.read(); same = True
    for n in a:
        nan += int(not (np.isfinite(a[n]).all() and np.isfinite(b[n]).all())); d = np.abs(a[n].astype(np.float64) - b[n])
        largest[n] = max(largest.get(n, 0), float(d.max())); scale[n] = max(scale.get(n, 0), float(np.abs(a[n]).max())); same = same and bool((d == 0).all())
    identical += same
    for c in (head, shared, full): c.free()
print(f"outputs: {len(used)} frames, {identical} bit-identical, {nan} with NaN or inf; largest difference (largest value): " + ", ".join(f"{n} {largest[n]:.2e} ({scale[n]:.2f})" for n in largest), flush=True)

def measure(label, build):
    slots = []
    for _ in range(STREAMS):
        calls = build(); slots.append((calls, ok(rt.cudaStreamCreate()), []))
    for calls, s, _ in slots:
        for _ in range(5): [c.run(s) for c in calls]
        ok(rt.cudaStreamSynchronize(s))
    begin = time.perf_counter(); n = 0
    while time.perf_counter() - begin < SECONDS:
        for calls, s, events in slots:
            for c in calls: c.run(s)
            e = ok(rt.cudaEventCreate()); ok(rt.cudaEventRecord(e, s)); events.append(e); n += 1
            if len(events) > 2: e = events.pop(0); ok(rt.cudaEventSynchronize(e)); ok(rt.cudaEventDestroy(e))
    for _, s, _ in slots: ok(rt.cudaStreamSynchronize(s))
    ms = (time.perf_counter() - begin) / n * 1e3
    for calls, _, _ in slots: [c.free() for c in calls]
    print(f"time,{label},streams={STREAMS},ms_per_frame={ms:.2f}", flush=True); return ms
example = min(used, key=lambda i: abs(int(counts[i]) - 20)); f = feeds(example); k = f["boxes"].shape[1]; print(f"timing with {k} boxes")
def made(name, given=None): c = Call(engines[name], k, given); c.write(f); return c
def split():
    s = made("shared"); return [s] + [made("head", {n: s.buffers[n] for n in s.outputs}) for _ in range(3)]
def head_only():
    s = made("shared"); s.run(stream); ok(rt.cudaStreamSynchronize(stream)); return [made("head", {n: s.buffers[n] for n in s.outputs})]
for _ in range(2):  # twice, to see the spread
    measure("full x1", lambda: [made("full")]); measure("shared x1", lambda: [made("shared")]); measure("head x1", head_only)
    a = measure("full x3", lambda: [made("full") for _ in range(3)]); b = measure("shared + head x3", split); print(f"saved per frame: {a - b:.2f} ms ({100 * (a - b) / a:.0f}%)", flush=True)
