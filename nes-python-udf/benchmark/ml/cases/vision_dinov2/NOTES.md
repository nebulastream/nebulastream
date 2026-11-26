# vision_dinov2: facebook/dinov2-small

Image feature extraction (self-supervised ViT-S/14, 22M parameters): an image embedding for similarity search. Input:
raw RGB pixels `[width, height, base64]`, the 9 test images of `tools/mlvision.py`.

## Model card code and usage code

- Model card code: `AutoImageProcessor` + `AutoModel`, `outputs.last_hidden_state`. The model card ends with the
  features. verbatim_pre.py is the model card's processor call.
- Usage code (not in the model card): what a user does with the embedding for similarity search. verbatim_post.py takes
  the CLS embedding, L2-normalizes it (`torch.nn.functional.normalize`), computes the cosine similarity against the
  embeddings of 5 reference images (matmul of the normalized embeddings), and gives the best match. These lines are not
  marked `# Wrapper`, because they are the user's code, not NES glue. The `# Wrapper` lines are the bytes in, the
  constants and the JSON out.
- Reference images: mirrored center crops (80 % of each side) of 5 test images ("cats on a couch", "bear",
  "stop sign", "teddy bears", "skier"). prepare.py computes their embeddings with the model card code and writes them to
  `generated/dinov2_references.py` (names, float32 [5, 384] as base64). The mirrored crop makes the best match of these
  test images known (near-duplicate search, a common use of DINOv2 features).

## Export

- `prepare.py` wraps `Dinov2Model` (eager attention): input `pixel_values` float32 [1, 3, 224, 224], output
  `pooler_output` float32 [1, 384]. In Dinov2Model, `pooler_output = last_hidden_state[:, 0]` (the CLS token after the
  final layer norm), so it is the CLS embedding of the model card's `last_hidden_state`. Opset 17, TorchScript
  exporter. The position embeddings (trained for 518x518) are interpolated to 16x16 patches during the trace.
- model.onnx: 88 MB. ONNX (onnxruntime) against a fresh torch model: max abs diff 3.0e-5.
- onnxruntime, 1 thread: about 220 ms per call.

## Pre and post

- pre: `BitImageProcessor` (torchvision backend): resize of the shorter side to 256 (bicubic, antialiased, on uint8),
  center crop 224x224, rescale 1/255, normalize (ImageNet mean, std). The port uses lib/torchvision_resample.py.
- post: result JSON `{"embedding": [384 floats, L2-normalized], "similarity": {name: cosine}, "best_match": name}`.
- Post UDF arguments: `BYTES` (the model output only).

## Agreement

- Model card code + usage code against pre + ONNX + verbatim post: same best match on 9 of 9 images, max abs diff 6.6e-7
  (embedding and similarities). The pre is the processor's default, so there is no shape compromise.
- Best matches: the 5 source images match their reference with a similarity of 0.90 to 0.96; the grayscale bear 0.925,
  the 224 crop of the cats 0.935. Images without a reference: coco-139 (living room) best "stop sign" at 0.115, the tiny
  20x15 cats "cats on a couch" at 0.211 (low similarities: no real match).
- Port pre against verbatim pre: max abs diff 4.8e-7.
- Port post against verbatim post: max abs diff 1.8e-7, same best match.
- Port pre + ONNX + port post against pre + ONNX + verbatim post: max abs diff 3.8e-7, same best match on 9 of 9.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (as vision_clip). Post: `json rtol=1e-5 atol=1e-6` (normalized values below 1).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:17) |
| verbatim_post.py | reject | 'Tensor[ndarray[float32,2]]' object has no attribute 'T' (verbatim_post.py:34) |
| port_pre.py | ok | |
| port_post.py | ok | |

The verbatim post uses only torch. The Codon torch shim has `F.normalize`, `argmax` and `item`, but no `Tensor.T` (and
no `.t()` or `@` on tensors, it seems from the shim source).

Codon timing (codon_diff runner, first round): port_pre 28 ms per row, port_post 1.7 ms per row, compile 16 to 19 s.

## Size of the port

- port_pre.py 17 code lines, port_post.py 17 code lines. No `NES:` changes.
- Uses lib/torchvision_resample.py (see vision_segformer/NOTES.md).

## Codon gaps

- None in the port.
- `Tensor.T` is not in the torch shim (verbatim_post.py).
