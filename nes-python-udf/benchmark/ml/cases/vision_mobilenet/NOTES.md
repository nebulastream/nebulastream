# vision_mobilenet: timm/mobilenetv3_small_100.lamb_in1k

ImageNet classification (1000 classes). Input: raw RGB pixels `[width, height, base64]`, the 9 test images of
`tools/mlvision.py`.

## Export

- `prepare.py` exports the timm model directly (it has one tensor in and one tensor out): input float32
  [1, 3, 224, 224], output `logits` float32 [1, 1000]. Opset 17, TorchScript exporter.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 2.4e-5 on the logits.
- `ovc` converts the model: Parameter f32 [1, 3, 224, 224], Result [1, 1000] (weights compressed to FP16 by default).

## Agreement

- Reference: the model card code (timm transforms, torch model, `torch.topk(output.softmax(dim=1) * 100, k=5)`), with the
  class names of `timm.data.ImageNetInfo`. Pre + ONNX + verbatim post gives the same top 5 on 9 of 9 images. The
  probabilities (in percent) differ by less than 1e-3.
- timm transforms: `Resize(256, bicubic)` of the shorter side (PIL), `CenterCrop(224)`, `ToTensor`, `Normalize`.
- Port pre against verbatim pre: max abs diff 0 (bit-exact).
- Port post against verbatim post: same labels, max abs diff 1.5e-5 (percent).

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (as vision_vit: an exact integer resize plus a few float32 operations).
Post: `json rtol=1e-5 atol=1e-6`.

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'timm' (verbatim_pre.py:17) |
| verbatim_post.py | reject | no module named 'torch' (verbatim_post.py:13) |
| port_pre.py | ok (E127) | before E127: diff, tensor-value on 3 of 9 rows (rows 0, 3, 6), round() |
| port_post.py | ok | |

The diff of port_pre.py (fixed in E127, the fork's round has Python semantics): the center crop uses `int(round((new_height - 224) / 2.0))`. For 58.5, CPython gives 58 (round
half to even) and Codon gives 59. The crop moves by one pixel. A probe copy of port_pre.py without `round()` is ok in
Codon, so `round()` is the only cause. The case keeps `round()`: it is what torchvision does.

Codon timing (codon_diff runner): port_pre 103 ms per row, port_post 1.4 ms per row, compile about 14 to 16 s.

## Size of the port

- port_pre.py 22 code lines, port_post.py 11 code lines.
- Uses lib/pil_resample.py (see vision_vit/NOTES.md: 86 code lines, a translation of Pillow's Resample.c, 1 `NES:`
  change).
- Labels: `generated/labels_timm_imagenet.py` (ImageNetInfo descriptions, made by prepare.py).

## Codon gaps

- `round(float)` rounds half away from zero (CPython: half to even) and returns a float, not an int
  (port_pre.py:33-34). Also seen in a probe: `round(2.5)` gives `3.0` in Codon and `2` in CPython.
- `np.full(tuple(shape_list), ...)` in lib/pil_resample.py, the same gap as vision_vit (already changed with `NES:`).
