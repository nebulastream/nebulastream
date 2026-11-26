# vision_clip: openai/clip-vit-base-patch32

Zero-shot image classification with 15 fixed candidate labels (cat, dog, bear, teddy bear, stop sign, skier, living
room, car, bird, horse, pizza, bicycle, airplane, boat, laptop), prompt template `"a photo of a {label}"`. Input: raw RGB
pixels `[width, height, base64]`, the 9 test images of `tools/mlvision.py`.

## Export

- The model in NES is only the image tower. `prepare.py` wraps `model.get_image_features(pixel_values).pooler_output`
  (eager attention): input `pixel_values` float32 [1, 3, 224, 224], output `image_embeds` float32 [1, 512] (projected,
  not normalized). Opset 17, TorchScript exporter. ONNX size 352 MB (the vision weights only).
- ONNX (onnxruntime) against a fresh torch model: max abs diff 7.2e-6 on the embedding.
- onnxruntime, 1 thread: about 170 ms per call (measured on a loaded machine).

## Text embeddings as constants

- The model card runs the text and the image through `CLIPModel` in one call. In NES, the text side is the same for
  every tuple, so `prepare.py` computes it once: `model.get_text_features(processor(text=prompts, padding=True))`
  `.pooler_output`, float32 [15, 512]. These values and `model.logit_scale` (the log value, 4.6052, so the scale is 100) are in
  `generated/clip_zero_shot.py`: `LABELS` (newline-joined), `TEXT_EMBEDS_SHAPE`, `TEXT_EMBEDS` (base64 of the float32
  bytes, 41 KB) and `LOGIT_SCALE`.
- Why base64 and not a list literal: 7680 floats as a nested list literal is a large module for Codon to compile (see
  the vocabulary modules, which use one string for the same reason). The UDF decodes it once at module load.
- To change the labels, change `LABELS` in `prepare.py` and run it again. The model in NES does not change.

## Pre and post

- Verbatim pre: `CLIPProcessor.from_pretrained(...)(images=image, return_tensors="pt")`. In transformers 5.24 the image
  processor is `CLIPImageProcessor`, the torchvision backend: shorter side to 224 (bicubic, antialiased), center crop
  224 (top = int((h - 224) / 2)), rescale and normalize fused as `(x - mean * 255) / (std * 255)`.
- Verbatim post: the end of `CLIPModel.forward` (normalize both embeddings with `_get_vector_norm`, `matmul`,
  `* logit_scale.exp()`, transpose) and the model card's `logits_per_image.softmax(dim=1)`. The text features and
  `logit_scale` are globals from the generated module, marked `# Wrapper`; in the model card they come from the model.
  Result: `{"label": ..., "scores": {label: probability}}`.
- Port pre: the same steps with numpy and `lib/pil_resample.py` (Pillow's bicubic resize), center crop with `//`,
  `x * (1/255)`, `(x - mean) / std`.
- Port post: numpy. The text embeddings are normalized once at module load; per call one dot product [15, 512] x [512],
  exp, softmax.

## Agreement

- Model card (full `CLIPModel` with text and image, `logits_per_image.softmax(dim=1)`) against pre + ONNX + verbatim
  post: same label on 9 of 9 images, max probability diff 1.3e-6.
- Port pre against verbatim pre: max abs diff 0.03 (about two uint8 levels, 1/255/0.27 per level). The cause is the
  torchvision bicubic resize, which is not equal to PIL's. Against `CLIPImageProcessorPil` (the PIL backend), the port
  is exact within float32 rounding: max abs diff 4.8e-7 on the 9 images and on 60 random sizes (5 to 400 px).
- Port post against verbatim post: same labels, max abs diff 8.3e-7.
- Port pre + ONNX + port post against pre + ONNX + verbatim post: same labels, max probability diff 0.0071.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (exact integer resize plus a few float32 operations). Post
`json rtol=1e-5 atol=1e-6`.

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:17) |
| verbatim_post.py | reject | no module named 'transformers.models.clip.modeling_clip' (verbatim_post.py:21) |
| port_pre.py | ok | |
| port_post.py | ok | |

Codon timing (codon_diff runner): port_pre 90 ms per row, port_post 1.4 ms per row, compile about 15 s.

## Size of the port

- port_pre.py 21 code lines, port_post.py 15 code lines.
- Uses lib/pil_resample.py (see vision_vit/NOTES.md).
- Constants: `generated/clip_zero_shot.py` (made by prepare.py).

## Codon gaps

None found. The module-level base64 decode, `reshape` with a tuple constant from another module, and the module-level
normalization of the text embeddings work in Codon.
