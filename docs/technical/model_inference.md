# Model Inference

This document describes how NebulaStream evaluates ML models inside a streaming
query. It is aimed at contributors who need to extend, debug, or replace the
current implementation.

## Overview

NebulaStream relies on [OpenVINO](https://docs.openvino.ai/2025/index.html) for model inference.
Models are converted into the OpenVINO Intermediate Representation (IR) — an XML topology plus a
binary weights blob — and executed by the OpenVINO runtime on the CPU device.
A model can also run on a GPU with TensorRT (see [Models on the GPU](#models-on-the-gpu)), or on a Cloud TPU with PJRT (see
[Models on the TPU](#models-on-the-tpu)).
For every query that contains a `MODEL_INFERENCE(...)` table-valued function,
NES converts the registered model to IR, instantiates a per-worker-thread
runtime, and invokes the model once per record.

Everything backend-specific lives in the `nes-inference` module. The logical
and physical operators (`InferModelLogicalOperator`,
`InferModelPhysicalOperator`) and the per-runtime wrapper (`InferenceRuntime`)
carry only generic concepts (imported payload, compiled payload, input/output
shapes). OpenVINO is the only backend today, but the abstractions allow for extensibility:

- `RuntimeBackend` (`nes-inference/runtime/include/RuntimeBackend.hpp`) is the
  abstract execution interface; `OpenVinoRuntimeBackend` is its only
  implementation, selected by `createRuntimeBackend()` in `InferenceRuntime.cpp`.
- `BackendTool.hpp` holds the backend-agnostic external-tool discovery
  (`$PATH` lookup, `--version` parsing, subprocess execution) used by importers.
- `Inference.hpp` exposes only `importModel` / `compileModel`; the module
  internals behind them are free to change.

## Tooling and integration boundary

One external binary is used:

- `ovc` — the OpenVINO model converter: ONNX (and other supported formats) → OpenVINO IR.

NES does not link against the converter. It is installed with
`pip install openvino` into a dedicated venv inside the development and
runtime Docker images (`docker/dependency/Development.dockerfile`,
`docker/runtime/RuntimeBase.dockerfile`); `nes-inference` discovers it on
`$PATH` and shells out to it.

The OpenVINO *runtime* library is linked into `nes-inference` (for reading the
converted IR back at import time, to scrape shapes) and into
`nes-inference-runtime` (for execution). No other target includes an OpenVINO
header.

### Installing the tools on bare metal

If you are running NES outside the provided Docker images you have to install
`ovc` yourself, with the same version the runtime checks against — see
`expectedOpenVinoVersion` in `nes-inference/src/BackendTool.hpp` (currently
`2025.3`), which must match the OpenVINO version of the vcpkg port NES links
against:

```sh
pip install openvino==2025.3.0
ovc --version  # sanity check
```

`ovc` must be reachable on the `$PATH` of every process that handles
`CREATE MODEL` — the coordinator for a deployed cluster, or the offline
`nebucli`. Workers do not need it: they receive the already-converted IR.
A version mismatch is treated as "tool unavailable": the version string is
parsed at startup, and on mismatch model import is disabled and queries that
try to register a model are rejected.

## Lifecycle

A model goes through four stages from registration to execution:

```
CREATE MODEL          parse              optimizer            lowering
─────────────►  catalog  ────►  name op  ────►  model op  ────►  physical op
   import       (OpenVINO IR)   (resolved       (executable      (per-thread
                                 schema)         payload)         runtime)
```

### 1. Registration

Models are registered before any query can reference them. Two paths feed
into the same `ModelStatementHandler`:

- SQL: `CREATE MODEL name ('/path/to/model.onnx') INPUT (...) OUTPUT (...);`
- Topology YAML: a top-level `models:` list (see
  `docs/guide/nebulastream-frontend.md`).

`RegisteredModel::create` validates the request, and the coordinator stores the model:

1. The path on disk must exist. The check happens wherever `CREATE MODEL`
   is processed — that is the coordinator for a deployed cluster, or the
   `nebucli` process for the offline CLI. The model file does **not** need
   to exist on the workers; only the importer's host needs it.
2. The model is converted to OpenVINO IR via `ovc`, producing an XML
   topology and a `.bin` weights blob.
3. The IR is read back through the OpenVINO runtime to scrape the
   input/output element types and tensor shapes.
4. The user-declared input/output schemas are validated against the
   model's tensors, per side, in one of two ways:
   - all fields `VARSIZED`: one field per tensor, in the order of the model's
     tensors. A field holds the raw bytes of its tensor in the tensor's element
     type (for example the `i64` token ids of a transformer).
   - all fields `FLOAT32`: one field per element of the model's only tensor,
     which must be a static `f32` tensor.
   The error messages list the model's tensors (name, element type, shape).
   This makes the `(model, schema)` pair an invariant carried downstream.

Once accepted, the catalog stores the IR — the XML as the primary payload and
the weights as the auxiliary payload, both refcounted byte buffers — keyed by
name.

### 2. Query parsing

A query references a model with the table-valued function

```sql
SELECT * FROM MODEL_INFERENCE(model_name, upstream_stream) INTO sink;
```

The parser does not resolve `model_name` — it builds an
`InferModelNameLogicalOperator` that carries only the literal name string
plus the list of input field names. The model itself is not yet attached.

The contract for input/output handling at this stage is:

- Every field name listed in the model's input schema must be present in
  the upstream stream's schema. Aliasing or projection upstream is the
  caller's responsibility.
- The model's output fields are appended to the operator's output schema.
- Every other upstream field is passed through unchanged.

### 3. Resolution

`InferModelResolutionRule` (a semantic-analyzer rule, see
`nes-query-optimizer/src/Rules/Semantic/`) walks the plan, looks each
`InferModelNameLogicalOperator` up in the catalog, and replaces it with
an `InferModelLogicalOperator` that owns the resolved `RegisteredModel`
(imported IR + validated schema).

The rule must run *before* `TypeInferenceRule`, because schema inference for the operator
depends on knowing the model's output fields, which only exist after
resolution. This ordering is enforced by `requiredBy()` in the rule.

### 4. Lowering

`LowerToPhysicalInferModel` in `nes-query-compiler` moves the model from its
imported stage to its executable stage via `compileModel(imported)` and
constructs an `InferModelPhysicalOperator` with it, the input field names, and
the output field names.

For OpenVINO there is no separate ahead-of-time compilation step: the IR is
what the runtime consumes, so `compileModel` only hands the payload to the next
lifecycle stage. Device-specific compilation happens inside OpenVINO when the
worker calls `ov::Core::compile_model` at pipeline setup, which is also why the
IR stays portable across heterogeneous workers.

### 5. Per-record execution

`InferModelPhysicalOperator` owns a `ThreadLocalRuntimeWrapper` (a
`shared_ptr` for pointer stability). At pipeline setup, the wrapper
allocates one `InferenceRuntime` per worker thread, each of which:

- Obtains an `ov::CompiledModel` for the model. The first thread to ask reads the
  IR through the process-wide `ov::Core`, reshapes it to the model's input shape
  and compiles it for the `CPU` device with `ACCURACY` execution mode and
  `LATENCY` performance hint; the result is cached process-wide, keyed by the IR
  payload and shape, so the remaining threads reuse it instead of recompiling.
- Creates its own `ov::InferRequest` from that compiled model.
- Allocates I/O byte buffers sized from the model's signature.

Per record, the operator:

1. Passes the inputs to the runtime: for VARSIZED fields, each field's data as
   one input tensor, wrapped as an `ov::Tensor` without a copy (the size of the
   data determines a dynamic dimension); for FLOAT32 fields, one f32 slot per
   field in a staging buffer, which is input 0.
2. Calls `infer()`.
3. Reads the outputs back into the record: for VARSIZED fields, a copy of each
   output tensor (its size follows from the output shape of this inference);
   for FLOAT32 fields, one f32 slot per field of output 0.

There are no batch optimizations. Each tuple is fed in and read out
individually, even though OpenVINO supports batched inputs in principle —
this is the most obvious place to optimize next.

## Models on the GPU

By default, a model runs in the pipeline of its operator, on the worker threads (OpenVINO on the CPU). With `'GPU' AS DEVICE`, it runs
on the GPU with TensorRT:

```sql
CREATE MODEL on_gpu ('model.onnx') INPUT (...) OUTPUT (...)
SET ('GPU' AS DEVICE, 3 AS CONCURRENT_CALLS, 'FP16' AS PRECISION, 'boxes:1x1x4,1x22x4,1x128x4' AS SHAPES);
```

`QueryDecomposition` cuts the plan at the operator into an `Inference` sink and an `Inference` source on the same node. The sink hands
each buffer to the source through an `InferenceChannel`, without a copy. The source runs the model on each row, writes the outputs into
their slots of the same buffer and passes the buffer on. A full channel lets the sink vote for backpressure.

The source has no thread of its own. One launch thread (`InferenceLaunchThread`) drives the models of all sources in the process: it
enqueues the calls and polls them, and it does not wait for the GPU. A call is the inference of one row. `CONCURRENT_CALLS` (default 4)
is the most calls of a model at the same time. They spread over all GPUs that CUDA shows (`CUDA_VISIBLE_DEVICES` selects them). The
same number limits the buffers that wait in the channel and in the source.

### TensorRT

The file of a model on the GPU is one of:

- **A `.plan` file**, a serialized TensorRT engine. NES reads it when the query starts. Its tensors map to the declared fields by
  position. `PRECISION` and `SHAPES` do not apply.
- **An `.onnx` file.** The worker builds the engine when the query starts, with the ONNX parser and the builder of TensorRT. This can take
  minutes. The engine goes into `$XDG_CACHE_HOME/nes/tensorrt-engine` (or `~/.cache/nes/tensorrt-engine`), under the content of the file,
  the options, the TensorRT version and the GPU type, as an engine runs only with those. `PRECISION` is `'FP32'` (the default) or `'FP16'`,
  which is faster, but values can overflow or underflow. `SHAPES` gives the smallest, the typical and the largest shape of each
  input with a dynamic extent (other than the batch, which is 1), as `tensor:smallest,typical,largest`, with `;` between the inputs.

All fields must be `VARSIZED`, one per tensor, holding the raw bytes of the tensor. The model file must be reachable by the worker, unlike
for a model on the CPU.

NES does not link TensorRT. It loads `libnvinfer.so.10`, `libnvonnxparser.so.10` (only to build an engine) and `libcudart.so.12` with
`dlopen` when a query with a model on the GPU starts. Only the NVIDIA driver must be installed.

`NES_TENSORRT_VERSION` selects the TensorRT release, whose API headers are in `nes-inference/runtime/thirdparty/tensorrt-<release>`:

| `NES_TENSORRT_VERSION` | TensorRT | CUDA runtime | GPUs |
|---|---|---|---|
| `10.9` (default) | 10.9.0.34 | 12.9.79 | Turing (SM 7.5) and newer |
| `10.4` | 10.4.0.26 | 12.6.77 | also Volta (SM 7.0, e.g. V100), which TensorRT 10.5 and later do not support |

NES uses the same TensorRT API with both releases. The libraries must be of the selected release:

- **Fetched by CMake.** With `NES_FETCH_GPU_LIBRARIES` (on by default on Linux x86_64 with an NVIDIA driver, that is, if
  `/dev/nvidiactl` exists), the configure step downloads the Debian packages `libnvinfer10`, `libnvonnxparsers10` and `cuda-cudart` of
  the release from NVIDIA's CUDA repository (1.3 GB for 10.4, 2 GB for 10.9) and checks their SHA-256. It keeps only the four libraries,
  in a directory per release in `~/.cache/nes/gpu-libraries` (`$XDG_CACHE_HOME/nes/gpu-libraries` if set, or `NES_GPU_LIBRARY_CACHE`).
  This happens once per machine and release, and all builds share them. NES opens them there by their full path (`openGpuLibrary`).
  `patchelf` makes two changes: `libnvinfer` opens its builder resource by name and has no RPATH, so it gets the RUNPATH `$ORIGIN`. The
  builder resource of 10.4 asks for an executable stack, which glibc 2.41 and later refuse for a library opened with `dlopen`, so that
  flag is cleared (the resource is data, the kernels that the builder chooses from). CMake uses the `patchelf` of the system, or else
  fetches its static release binary for this step only.
- **From the library path**, otherwise, for example through `LD_LIBRARY_PATH`.

The systests of the `GPU` group need a GPU, and the default systest runs exclude that group.

A call works as follows (`TensorRtBackend.cpp`):

- Each call slot has a CUDA stream, an event and memory of its own on the GPU and in pinned host memory. A call copies its inputs to
  the GPU, enqueues the model and the copies of the outputs back, and records the event.
- Each call slot keeps one execution context per input shape, as a new shape costs milliseconds of CPU time. All contexts of a GPU share
  the engine's weights.
- The second run of a context is captured in a CUDA graph, and later runs replay it with one launch.
- Inputs and outputs of at least 1 MiB are not copied on the host: they are in buffers of pinned memory (`PinnedBuffers`, at most 8 GiB),
  which the GPU reads and writes. The `Inference` sink names that pool as the provider of its input buffers
  (`ExecutablePipelineStage::getInputBufferProvider`), so the pipeline in front writes the values into it. The source attaches the
  pinned buffer of an output to its row as a child buffer.
- TensorRT reads the values of a shape tensor on the host in each run and frees GPU memory for it, which waits for the whole GPU. NES
  refuses an engine with such an input.

## Models on the TPU

With `'TPU' AS DEVICE`, a model runs on a Cloud TPU of Google, through PJRT, the C API with which the backends of XLA run compiled
programs. The model is a StableHLO module in the MLIR text format (`.mlir`), for example exported from JAX (`jax.export`) or PyTorch
(`torch.export` and `torch_xla`). ONNX models do not run on the TPU.

```sql
CREATE MODEL detector ('detector.mlir') INPUT (image VARSIZED) OUTPUT (boxes VARSIZED, scores VARSIZED)
SET ('TPU' AS DEVICE, 4 AS CONCURRENT_CALLS);
```

The plan is cut at the operator into an `Inference` sink and source, as for the GPU, and the launch thread drives the calls. The tensors
follow from the signature of the function `@main` of the module: each must have a static shape, and all fields are `VARSIZED`, one per
tensor in the order of `@main`, holding the raw bytes of the tensor. `CONCURRENT_CALLS` is the most calls at the same time; they spread
over the TPU chips. The worker reads the module when the query starts, so it must be reachable there.

A call works as follows (`PjrtBackend.cpp`):

- The plugin compiles the module once, as a portable executable, so that a call can run on any chip. One client serves the whole
  process, as a TPU accepts one client at a time.
- A call copies its inputs to the chip of its call slot, executes, and copies the outputs back to host memory of the slot. All steps are
  asynchronous, and the launch thread polls the events of the copies back.
- The compile options are the few fields of `CompileOptionsProto` that NES needs, serialized by hand: one replica, one partition, a
  portable executable.

NES does not link the plugin. It loads `libtpu.so`, the PJRT plugin of Cloud TPUs, with `dlopen`, and only the header of PJRT
(`pjrt_c_api.h`, Apache 2.0) is in `nes-inference/runtime/thirdparty/pjrt`. PJRT keeps its API compatible within a major version, as each
struct carries its size, so a plugin of another minor version works.

- **Fetched by CMake.** With `NES_FETCH_TPU_LIBRARIES` (off by default), the configure step downloads the wheel of `libtpu` 0.0.54
  (140 MB, from PyPI) as a plain zip archive, checks its SHA-256 and keeps only `libtpu.so`, in `~/.cache/nes/tpu-libraries`
  (`$XDG_CACHE_HOME/nes/tpu-libraries` if set, or `NES_TPU_LIBRARY_CACHE`), once per machine. NES opens it there by its full path.
- **From the library path**, otherwise.
- **Another PJRT plugin**, with `NES_PJRT_PLUGIN`, runs the same models without a TPU, for example the plugin of XLA for NVIDIA GPUs
  (`xla_cuda_plugin.so` from the package `jax-cuda12-pjrt`, with the CUDA libraries of `jax-cuda12-plugin[with-cuda]` next to it).
  The systests of the `TPU` group run so, and the default systest runs exclude that group.

`libtpu` works only on a TPU VM of Google Cloud: when it loads, it asks the metadata server of the VM for the TPU, and elsewhere it waits
for that server for minutes. NES loads it only when a query with a model on the TPU starts.

## Constraints and known limitations

### From the importer

- Element types: f32, f64, f16, bf16, i8 to i64, u8 to u64 and boolean, on both
  sides. Conversion runs with `--compress_to_fp16=False` so weights are kept at
  full precision.
- Any number of input and output tensors (with VARSIZED fields, one per tensor).
- A dynamic leading (batch) dimension of a tensor of rank >= 2 is resolved to 1:
  inference evaluates the model once per tuple. An input may have one more dynamic
  dimension (a sequence length, say), which the size of its field determines in
  each inference; with more than one, the model is rejected. Outputs may have any
  dynamic dimensions: their size is known after the inference.
- An input tensor of rank >= 2 whose leading (batch) dimension is fixed above 1 is
  rejected: such a model wants several samples per invocation, which single-tuple
  inference cannot supply. The check is not applied to the output tensor, where a
  leading dimension above 1 is a per-sample result rather than a batch.
- Accepted inputs are the formats `ovc` handles: `.onnx`, `.pb`, `.pbtxt`,
  `.meta`, `.tflite`, `.pdmodel`, `.pt2`, or a SavedModel directory.

### From the runtime configuration

| Setting                                | Implication                                                                                                                          |
|----------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------|
| device `CPU`                           | No GPU/NPU targets. The vcpkg OpenVINO port is built with the `cpu` and `ir` features only.                                           |
| `ExecutionMode::ACCURACY`              | OpenVINO will not trade numerical accuracy for speed (no implicit bf16/fp16 downcasting on capable CPUs).                             |
| `PerformanceMode::LATENCY`             | Optimizes single-request latency rather than throughput; combined with one `InferRequest` per worker thread, NES owns the parallelism. |
| shared `ov::Core` behind a mutex       | Model loading is serialized across worker threads, and compiled models are cached so each distinct model is compiled once per process. Only setup is affected — `infer()` runs unsynchronized. |

### Other operational caveats

- Conversion is not cached. Registering the same model file twice under
  different names runs `ovc` twice. Compilation *is* cached, but only within a
  process and for the process lifetime — the cache has no eviction, so a worker
  that loads many distinct models keeps every compiled model alive.
- `ovc` is version-pinned (see `expectedOpenVinoVersion`) and its
  `--version` output is checked at startup; a mismatch disables model
  import.
- Model files must be reachable by the process that handles `CREATE MODEL`,
  not by the workers (except for models on the GPU, whose source reads the file again). The catalog ships the converted IR, not the original
  ONNX, across the wire.

## Glossary

- **IR** — OpenVINO's Intermediate Representation: an XML file describing the
  network topology plus a `.bin` file holding the weights. This is what `ovc`
  emits and what the catalog stores and ships to workers.
- **`ovc`** — the OpenVINO model converter CLI, shipped in the `openvino`
  Python package.
- **`ov::Core`** — the OpenVINO runtime entry point: reads IR, compiles a
  model for a device, and owns the plugin registry. NES keeps one per process.
- **`ov::InferRequest`** — a single executable instance of a compiled model
  with its own state. NES holds one per worker thread.
