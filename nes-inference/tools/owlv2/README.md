# OWLv2 on the TPU path

A test of models on the TPU (`'TPU' AS DEVICE`, see `docs/technical/model_inference.md`) with a real detection model: OWLv2 base
(`google/owlv2-base-patch16-ensemble`, open-vocabulary detection) on a COCO image with two cats and two remote controls.

- `export_owlv2.py` exports the image path of OWLv2 to a StableHLO module (`owlv2_base.mlir`, 730 MB, the weights as constants) and
  writes the input of NES (`input.csv`: the image and the embeddings of four text queries, as base64 of raw f32) and the outputs of
  the Hugging Face model in PyTorch (`*.f32`) as the reference.
- `OwlV2Tpu.test` runs the model in NES. Its expected result is a placeholder, so the systest reports a mismatch; the result file is
  what counts.
- `compare_owlv2.py` compares the result file with the reference and prints the best detection per query.

Model: `pixel_values f32[1,3,960,960]`, `query_embeds f32[1,4,512]` -> `boxes f32[1,3600,4]` (cx, cy, w, h in [0, 1]),
`logits f32[1,3600,4]`, `objectness f32[1,3600]`. 3600 = 60 x 60 patches of 16 pixels.

## 1. Export (CPU only, about a minute)

The export runs on the CPU, in a Python environment of its own: `torch_xla` 2.9.0 is its last release and needs `torch` 2.9.0.
`torch_xla` loads `libpython3.12.so`, which the Python of uv has in its `lib` directory. On a TPU VM, `PJRT_DEVICE=CPU` keeps
`torch_xla` off the TPU, which the NES worker needs.

```shell
uv venv --python 3.12 /tmp/owlv2-env
uv pip install --python /tmp/owlv2-env/bin/python --extra-index-url https://download.pytorch.org/whl/cpu \
    --index-strategy unsafe-best-match "torch==2.9.0+cpu" "torch_xla==2.9.0" transformers pillow scipy
export LD_LIBRARY_PATH=$(/tmp/owlv2-env/bin/python -c "import sys; print(sys.base_prefix)")/lib
PJRT_DEVICE=CPU /tmp/owlv2-env/bin/python -I nes-inference/tools/owlv2/export_owlv2.py /tmp/owlv2-out
```

On a TPU VM, `torch_xla` reads the TPU type from the metadata server at import and fails without it (`KeyError: 'ACCELERATOR_TYPE'`, even with
`PJRT_DEVICE=CPU`). Set `TPU_SKIP_MDS_QUERY=1 TPU_ACCELERATOR_TYPE=v6e-1` (any TPU type) for the export.

It needs the internet (PyPI, download.pytorch.org, huggingface.co, images.cocodataset.org) and about 3 GB of disk.

## 2. Run in NES

Build NES with the TPU plugin: on a TPU VM `-DNES_FETCH_TPU_LIBRARIES=ON` (fetches libtpu); on a machine with an NVIDIA GPU instead
`-DNES_PJRT_PLUGIN=<path>/xla_cuda_plugin.so`, from `uv pip install "jax-cuda12-plugin[with-cuda]==0.12.1" "jax-cuda12-pjrt==0.12.1"`
(`<venv>/lib/python3.12/site-packages/jax_plugins/xla_cuda12/xla_cuda_plugin.so`).

The row holds an image of 11 MB as base64 (15 MB). It needs buffers that hold it, the memory for them, and one worker, as the
network channel between two workers does not take such buffers:

```shell
<build>/nes-systests/systest/systest -t nes-inference/tools/owlv2/OwlV2Tpu.test --data /tmp/owlv2-out \
    --workingDir /tmp/owlv2-run --query-timeout 1800 --clusterConfig nes-systests/configs/topologies/single-node.yaml \
    -- --worker.default_query_execution.operator_buffer_size=33554432 --worker.total_memory_in_bytes=17179869184
/tmp/owlv2-env/bin/python -I nes-inference/tools/owlv2/compare_owlv2.py \
    "$(find /tmp/owlv2-run -name '*OWLV2TPU_1.csv')" /tmp/owlv2-out
```

The result file is the CSV in the working directory whose name ends with `OWLV2TPU_1.csv` (the systest derives the name from the path of
the test file).

## Expected result

On an A100 with XLA's PJRT plugin for CUDA (2026-12-11): the same five best patches per query as PyTorch on the CPU, except the fifth
for "dog". The best scores agree to three digits (cat 0.663, remote control 0.786, dog 0.04, ball 0.013), and the boxes of the best
patches to 0.0005. The largest differences (logits up to 1.3, boxes up to 0.14) are in patches without objects: XLA multiplies f32
matrices with TF32 on an A100, and with bfloat16 passes on a TPU by default.
