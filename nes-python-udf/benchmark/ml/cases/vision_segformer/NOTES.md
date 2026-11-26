# vision_segformer: nvidia/segformer-b1-finetuned-ade-512-512

Semantic segmentation, ADE20k (150 classes). Input: raw RGB pixels `[width, height, base64]`, the 9 test images of
`tools/mlvision.py`.

## Export

- The processor's size is fixed (512x512), so the verbatim pre needs no change.
- `prepare.py` wraps `SegformerForSemanticSegmentation`: input `pixel_values` float32 [1, 3, 512, 512], output `logits`
  float32 [1, 150, 128, 128] (a quarter of the input size). Opset 17, TorchScript exporter. model.onnx: 55 MB.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 5.9e-5.
- `ovc` converts the model: Parameter f32 [1, 3, 512, 512], Result [1, 150, 128, 128].
- onnxruntime, 1 thread: about 830 ms per call.
- The model output is large: 150 x 128 x 128 float32 = 9.8 MB per tuple (inputs/post.jsonl: 113 MB for 9 rows, not
  committed).

## Pre and post

- pre: `SegformerImageProcessor` (the model card's `SegformerFeatureExtractor` is gone in transformers 5): resize to
  512x512 (torchvision, bilinear, antialiased, on uint8), rescale 1/255, normalize (ImageNet mean, std).
- post: `processor.post_process_semantic_segmentation(outputs, target_sizes=[(height, width)])` (transformers docs; the
  image-segmentation pipeline does the same): `F.interpolate` of the logits to the image size (bilinear,
  align_corners=False), argmax over the classes. The result: per label of the pipeline (`np.unique` of the map, in
  class-id order), the pixel count of its mask, as JSON `[{"label": ..., "pixels": ...}, ...]`. A full class map is
  width x height values; the counts are compact and exact (integers), and they show each label's share of the image.
- Post UDF arguments: `INT64, INT64, BYTES` (original width, height, logits). Rows of inputs/post.jsonl:
  `[width, height, {"b64": ...}]`. In e2e the post takes the width and height of the pre source, as vision_yolos
  (`a0, a1, probabilities`).
- Labels: `generated/labels_segformer_ade20k.py` (config.json id2label, made by prepare.py). Note: label 7 is `"bed "`
  with a trailing space (as in config.json).

## Agreement

- Pipeline: `pipeline("image-segmentation")` and pre + ONNX + verbatim post give the same labels and the same pixel
  counts on 9 of 9 images.
- Port pre against verbatim pre: max abs diff 4.8e-7 (float32 rounding only; the uint8 resize is exact, see
  lib/torchvision_resample.py).
- Port post against verbatim post: equal results on 9 of 9 images (same labels, same pixel counts).
- Port pre + ONNX + port post against pre + ONNX + verbatim post: equal on 9 of 9 images.

## CPython time per call (1 torch thread, 9 test images, mostly 320x240)

| UDF | ms per call |
|---|---|
| verbatim_pre | 3.9 |
| port_pre | 41 |
| verbatim_post | 140 to 151 |
| port_post | 162 to 165 |

The post is heavy: interpolate gives 150 x 240 x 320 values (46 MB of float32) and the argmax reads them all. The numpy
port is about 1.1 times the torch time.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (as vision_vit). Post: `json rtol=0 atol=0` (pixel counts are integers).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:18) |
| verbatim_post.py | reject | no module named 'transformers' (verbatim_post.py:23) |
| port_pre.py | ok | |
| port_post.py | ok | |

Codon timing (codon_diff runner, first round): port_pre 217 ms per row (CPython port 41 ms), port_post 1118 ms per row
(CPython port 162 ms), compile 17 to 19 s.

## Size of the port

- port_pre.py 14 code lines, port_post.py 15 code lines.
- lib/torchvision_resample.py (new, see below), lib/torch_interpolate.py (new): `F.interpolate` bilinear and bicubic,
  align_corners=False, in numpy (50 code lines). Not copied code: written after PyTorch's CPU kernels.

## Exactness of the numpy ports of PyTorch

- `lib/torchvision_resample.py`: transformers 5 resizes with torchvision on uint8. On CPU, torchvision's kernel is a port
  of Pillow's Resample.c with int16 weights: per pass the fraction bits are the largest number with which the largest
  weight fits in 15 bits (Pillow: always 22), and the horizontal pass is always first. With these two changes the port
  gives torchvision's pixels exactly (bilinear and bicubic, 9 test images, to 518, 512 and 100 pixels). With Pillow's
  22 bits (lib/pil_resample.py), bicubic differs by up to 2 levels on 0.4 to 0.8 % of the pixels; this is also the
  1-level difference of vision_vit.
- `lib/torch_interpolate.py`: float32 like PyTorch, the width interpolated first, then the height. Against
  `F.interpolate` on random data: bilinear max abs diff 3.8e-6 (values up to about 20), 66 % of the values bit-equal;
  no argmax difference on 150 x 240 x 320 maps. PyTorch's bicubic weights compute the source position with a fused
  multiply-add (one rounding); the port gets the same position in float64. Bilinear rounds after each operation. The
  remaining differences come from FMA in PyTorch's interpolation sums.

## Codon gaps

- None that need a change: the port compiles as it is.
- Speed: Codon is 5 (pre) and 7 (post) times slower than CPython with numpy. See `repros/perf_interpolate_ops.py`.
