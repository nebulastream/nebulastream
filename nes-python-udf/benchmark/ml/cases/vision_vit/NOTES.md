# vision_vit: google/vit-base-patch16-224

ImageNet classification (1000 classes). Input: raw RGB pixels `[width, height, base64]`, 9 test images from
`tools/mlvision.py` (6 COCO val2017 images at most 320 px, a 20x15 image, a grayscale image, a 224x224 crop).

## Export

- `prepare.py` wraps `ViTForImageClassification` (eager attention): input `pixel_values` float32 [1, 3, 224, 224], output
  `logits` float32 [1, 1000]. Opset 17, TorchScript exporter.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 1.4e-5 on the logits.
- `ovc` converts the model: Parameter f32 [1, 3, 224, 224], Result [1, 1000]. Note: `ovc` compresses the weights to FP16
  by default.

## Agreement

- Pipeline: `pipeline("image-classification", top_k=5)` and pre + ONNX + verbatim post give the same top-5 labels on 9 of
  9 images. The scores differ by less than 1e-4.
- In transformers 5.24, `ViTImageProcessor` is the torchvision backend (`ViTImageProcessorPil` is the PIL one). The
  torchvision resize of uint8 images is not always equal to PIL's resize when the image gets smaller.
- Port pre against verbatim pre: max abs diff 0.0078 (one uint8 level, 1/127.5). The port resize is equal to PIL's resize
  (0 differences on 225 random sizes, bilinear and bicubic). Against `ViTImageProcessorPil`, the max abs diff is 6e-8.
- Port post against verbatim post: same labels, max abs diff 4.2e-7.
- Port pre + ONNX + port post against pre + ONNX + verbatim post: same labels, max score diff 9.5e-4.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6`. The resize is integer arithmetic and must be exact. The float32 steps are one
multiply, one subtract and one divide per value in [-1, 1]. A float32 implementation that rounds differently is wrong by a
few ulps (about 1e-7). A resize that is off by one level is wrong by 0.0078. Post: `json rtol=1e-5 atol=1e-6`.

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:15) |
| verbatim_post.py | reject | no module named 'torch' (verbatim_post.py:15) |
| port_pre.py | ok | (after one `NES:` change in lib/pil_resample.py) |
| port_post.py | ok | |

Codon timing (codon_diff runner): port_pre 56 ms per row, port_post 1.4 ms per row, compile about 13 to 15 s.

## Size of the port

- port_pre.py 13 code lines, port_post.py 11 code lines.
- lib/pil_resample.py: 86 code lines. It is a translation of Pillow's `Resample.c` (Pillow has no Python resize), not
  copied code. 1 `NES:` change (4 lines). It includes Pillow 11+'s pass order: vertical first if the height gets smaller
  by more than twice the width change.
- Labels: `generated/labels_vit_imagenet.py` (config.json id2label, made by prepare.py).

## Codon gaps

- `np.full(tuple(shape_list), ...)`: a tuple made from a list is no static shape. Codon fails in numpy `empty`
  (lib/pil_resample.py:90 before the `NES:` change).
