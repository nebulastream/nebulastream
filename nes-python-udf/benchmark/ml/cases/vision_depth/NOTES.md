# vision_depth: depth-anything/Depth-Anything-V2-Small-hf

Monocular depth estimation (relative depth; DPT head on a DINOv2 backbone, 25M parameters). Input: raw RGB pixels
`[width, height, base64]`, the 9 test images of `tools/mlvision.py`.

## Export

- Fixed input size: 518x518. The processor's default (`keep_aspect_ratio=True`, `ensure_multiple_of=14`, size 518)
  scales the side that changes least to 518 and the other side to the nearest multiple of 14. So the input shape depends
  on the aspect ratio (320x240 gives 518x686, 240x320 gives 686x518), and NES needs one fixed shape.
  Choices: (1) one fixed size for all images (stretch), (2) one model per aspect ratio, (3) pad to a square. A user with
  one camera has one image size and gets one shape from the default. For mixed sizes, the fixed-shape ONNX exports of
  Depth Anything (e.g. the Depth-Anything-ONNX project) use 518x518, and (2) needs a query per aspect ratio. The case uses
  (1): the verbatim pre calls the processor with `size={"height": 518, "width": 518}, keep_aspect_ratio=False`. The post
  interpolates the depth back to the image size, so the depth map fits the image.
- `prepare.py` wraps `AutoModelForDepthEstimation` (DepthAnythingForDepthEstimation): input `pixel_values` float32
  [1, 3, 518, 518], output `predicted_depth` float32 [1, 518, 518]. Opset 17, TorchScript exporter. model.onnx: 99 MB.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 1.7e-4 (depth up to about 10).
- `ovc` converts the model: Parameter f32 [1, 3, 518, 518], Result [1, 518, 518].
- onnxruntime, 1 thread: about 2.3 s per call.

## Pre and post

- pre: `AutoImageProcessor` (DPTImageProcessor, torchvision backend): resize to 518x518 (bicubic, antialiased, on
  uint8), rescale 1/255, normalize (ImageNet mean, std).
- post: the model card's `torch.nn.functional.interpolate(predicted_depth.unsqueeze(1), size=image.size[::-1],
  mode="bicubic", align_corners=False)` (`post_process_depth_estimation` of the pipeline does the same). The result is
  the depth map [height, width] as float32 bytes (the pipeline's `predicted_depth`). The pipeline's `depth` image
  (scaled to 0..255, truncated to uint8) is not the result: truncation makes 1-level differences at bin edges, and
  codon_diff's `f32` mode compares float32 values.
- Post UDF arguments: `INT64, INT64, BYTES` (original width, height, predicted_depth). Rows of inputs/post.jsonl:
  `[width, height, {"b64": ...}]`. In e2e the post takes the width and height of the pre source, as vision_yolos
  (`a0, a1, probabilities`).
- The model output is 1 MB per tuple (518 x 518 float32), the result 300 KB for 320x240.

## Agreement

- Pipeline (`pipeline("depth-estimation")`, aspect ratio kept) against pre (518x518) + ONNX + verbatim post: correlation
  of the depth maps 0.990 to 0.999 (1.0000 for the 224x224 crop, a square image), mean difference of the normalized
  `depth` images 1.3 to 7.3 uint8 levels (0 for the square image). The cause is the stretch to 518x518, not the UDFs.
- Port pre against verbatim pre: max abs diff 4.8e-7 (float32 rounding only; the resize is exact with
  lib/torchvision_resample.py). With lib/pil_resample.py (Pillow's 22-bit weights) the diff was 0.035 (2 uint8 levels on
  0.5 % of the pixels), and port pre + ONNX + port post differed by up to 7.5 % of the depth range at single pixels.
- Port post against verbatim post: max abs diff 1.05e-5, at most 3.0e-6 relative to max(|depth|, 1).
- Port pre + ONNX + port post against pre + ONNX + verbatim post: max abs diff 4.5e-6 of the depth range, at most 1 level
  in the normalized depth image.

## CPython time per call (1 torch thread, 9 test images, mostly 320x240)

| UDF | ms per call |
|---|---|
| verbatim_pre | 4.8 |
| port_pre | 63 |
| verbatim_post | 1.4 |
| port_post | 2.0 to 2.1 |

The post interpolates one channel only, so it is light (unlike vision_segformer's 150 channels).

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (as vision_vit). Post: `f32 rtol=1e-5 atol=1e-5` (depth values up to about 10;
the port against torch differs by up to 1.05e-5 in CPython; Codon against the CPython port is the gate).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:21) |
| verbatim_post.py | reject | cannot import name 'interpolate' from 'nes-codon-plugins.torch.nn.functional' (verbatim_post.py:25) |
| port_pre.py | ok | |
| port_post.py | ok | |

The verbatim post uses only torch; the Codon torch shim has no `F.interpolate`. With it (the numpy code of
lib/torch_interpolate.py), the published code would compile.

Codon timing (codon_diff runner, first round): port_pre 297 ms per row (CPython port 63 ms), port_post 31 ms per row
(CPython port 2.1 ms), compile 16 to 20 s.

## Size of the port

- port_pre.py 14 code lines, port_post.py 7 code lines.
- lib/torchvision_resample.py and lib/torch_interpolate.py (new; see vision_segformer/NOTES.md).

## Codon gaps

- None that need a change: the port compiles as it is.
- `torch.nn.functional.interpolate` is not in the torch shim (verbatim_post.py).
- Speed: Codon is 5 (pre) and 15 (post) times slower than CPython with numpy: numpy advanced indexing (the gathers of
  the resize and of interpolate), see `repros/perf_interpolate_ops.py` and `repros/perf_numpy_resample_ops.py`.
