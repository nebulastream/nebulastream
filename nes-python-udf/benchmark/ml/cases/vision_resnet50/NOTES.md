# vision_resnet50: microsoft/resnet-50

ImageNet classification (1000 classes) with transformers (`AutoImageProcessor`, `ResNetForImageClassification`, as in
the model card). Input: raw RGB pixels `[width, height, base64]`, the 9 test images of `tools/mlvision.py`.

## Export

- `prepare.py` wraps `ResNetForImageClassification`: input `pixel_values` float32 [1, 3, 224, 224], output `logits`
  float32 [1, 1000]. Opset 17, TorchScript exporter. ONNX size 102 MB.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 3.0e-5 on the logits.
- onnxruntime, 1 thread: about 135 ms per call (measured on a loaded machine).

## Pre and post

- Verbatim pre: `AutoImageProcessor.from_pretrained("microsoft/resnet-50")(image, return_tensors="pt")`. In transformers
  5.24 this is `ConvNextImageProcessor`, the torchvision backend. With shortest edge 224 (less than 384) it resizes the
  shorter side to `int(224 / crop_pct)` = 256 (bicubic, antialiased), center crops 224 (top = int((h - 224) / 2)), and
  does rescale and normalize fused as `(x - mean * 255) / (std * 255)` (ImageNet mean and std).
- Verbatim post: the model card's `logits.argmax(-1).item()` and `model.config.id2label[...]`, plus the top 5 of the
  image-classification pipeline (softmax, topk). `model.config.id2label` is a global (`# Wrapper`), as in vision_vit.
- Labels: config.json's id2label is the same list as google/vit-base-patch16-224's, so the case uses
  `generated/labels_vit_imagenet.py`. `prepare.py` checks this (and writes the module if it is missing).
- Port pre: the same steps with numpy and `lib/pil_resample.py` (Pillow's bicubic resize), crop with `//`,
  `x * (1/255)`, `(x - mean) / std`. Port post: the same file as vision_vit/port_post.py (numpy softmax, argsort).

## Agreement

- Pipeline: `pipeline("image-classification", top_k=5)` and pre + ONNX + verbatim post give the same top-5 labels on 9 of
  9 images, scores differ by less than 1e-4. The pipeline also gives the model card's argmax label.
- Port pre against verbatim pre: max abs diff 0.035 (about two uint8 levels, 1/255/0.225 per level). The cause is the
  torchvision bicubic resize, which is not equal to PIL's. Against `ConvNextImageProcessorPil` (the PIL backend), the
  port is exact within float32 rounding: max abs diff 7.2e-7 on the 9 images and on 60 random sizes (5 to 400 px).
- Port post against verbatim post: same labels, max abs diff 1.7e-6.
- Port pre + ONNX + port post against pre + ONNX + verbatim post: same labels, max score diff 0.0020.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6`, post `json rtol=1e-5 atol=1e-6` (as vision_vit).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:17) |
| verbatim_post.py | ok | (the torch shim covers frombuffer, reshape, argmax, softmax, topk, tolist) |
| port_pre.py | ok | |
| port_post.py | ok | |

Codon timing (codon_diff runner): port_pre 105 ms per row (resize to 256 on the short side, then crop), port_post
1.4 ms per row, verbatim_post 1.4 ms per row, compile about 12 to 15 s.

## Size of the port

- port_pre.py 22 code lines, port_post.py 11 code lines.
- Uses lib/pil_resample.py (see vision_vit/NOTES.md).

## Codon gaps

None found. The crop uses `int((h - 224) / 2.0)` in transformers, which is the same as `(h - 224) // 2` for h >= 224,
so the `round()` gap of vision_mobilenet does not apply.
