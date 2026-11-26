# vision_yolos: hustvl/yolos-tiny

COCO object detection (91 labels and "no object", 100 detection tokens). Input: raw RGB pixels `[width, height, base64]`,
the 9 test images of `tools/mlvision.py`.

## Export

- Fixed input size: 512x512. The processor's default size (shorter side 512, longer side at most 1333) depends on the
  aspect ratio, and NES needs one fixed shape. The verbatim pre calls the processor with `size={"height": 512,
  "width": 512}`. This stretches the image. Why not resize and pad: YOLOS has no pixel mask. With padding, the boxes are
  relative to the padded image, and `post_process_object_detection` with the original size gives wrong boxes. With the
  stretch, the boxes are relative to the image, so the model card's `target_sizes` stay correct.
- Stock export (as optimum exports object-detection models; no wrapper for NES): `prepare.py` exports
  `YolosForObjectDetection` (eager attention) with input `pixel_values` float32 [batch, 3, 512, 512] and outputs
  `logits` float32 [batch, 100, 92] and `pred_boxes` float32 [batch, 100, 4]. Dynamic batch; the image size stays fixed
  (the case's choice above; height and width would also be two dynamic dimensions, and NES allows one). The model also
  returns `last_hidden_state`; as optimum's export, the ONNX model keeps only `logits` and `pred_boxes`
  (`onnx.utils.extract_model` after the export). The exporter writes the second output dimension as a symbolic name
  (`Addlogits_dim_1`); it is always 100. Opset 17, TorchScript exporter. The position embeddings are interpolated for
  512x512 during the trace.
- Removed: the `SingleTensor` wrapper that concatenated logits and pred_boxes into one [1, 100, 96] output, and the
  split in the post UDFs. The post takes one argument per output.
- model.json: `pixel_values = pre($0, $1, $2)`, outputs `logits, pred_boxes`, `post($0, $1, logits, pred_boxes)`.
- ONNX (onnxruntime) against a fresh torch model: max abs diff 1.3e-3 over both outputs (logits up to about 20, after 12
  layers).
- model.onnx 26 MB. onnxruntime, 1 thread: about 0.64 s per call.

## Agreement

- Post UDF arguments: `INT64, INT64, BYTES, BYTES` (original width, height, logits, pred_boxes). Rows of
  inputs/post.jsonl: `[width, height, {"b64": logits}, {"b64": pred_boxes}]`. In e2e the post takes width and height of
  the pre source (`$0`, `$1` in model.json).
- Pipeline: `pipeline("object-detection")` with threshold 0.9 uses the default size, not 512x512. Two detections match if
  they have the same label and an IoU of at least 0.5. The detections match on 7 of 9 images. The 2 images with
  differences:
  - coco-39769: the pipeline finds 2 remotes, 512x512 finds 1.
  - coco-139: the pipeline finds a person, 512x512 finds a vase.
  - (coco-776: 512x512 finds a second teddy bear. It overlaps the first one, so the match test counts the image as
    equal.)
  The cause is the stretch to 512x512, not the UDFs.
- Port pre against verbatim pre: max abs diff 4.8e-7. The images get larger here, and the torchvision resize is equal to
  PIL's.
- Port post against verbatim post: same labels, max abs diff 2.4e-7.
- Port pre + ONNX + port post: the same detections as pre + ONNX + verbatim post on 9 of 9 images.

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6` (as vision_vit). Post: `json rtol=1e-5 atol=1e-4`. The boxes are pixel
coordinates up to 320, computed in float32 (1 ulp at 256 is 3e-5).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:18) |
| verbatim_post.py | reject | no module named 'torch' (verbatim_post.py:18) |
| port_pre.py | ok | |
| port_post.py | ok | (after two `NES:` changes) |

Rejects of port_post.py before the changes:
1. `unsupported operand type(s) for >: 'float32' and 'float'` (port_post.py:43, `scores[i] > THRESHOLD`).
2. `Python UDF requires unsupported external functions cnp_exp_float32; only the NES Codon compatibility ABI is
   available` (port_post.py:33, `np.exp(logits - logits.max(axis=1, keepdims=True))`). With `.astype(np.float64)`, the
   error names `cnp_exp_float64`.

Codon timing (codon_diff runner): port_pre 212 ms per row, port_post 1.5 ms per row, compile about 15 to 16 s. After
the stock export (two post arguments): port_pre 91 ms per row, port_post 1.4 ms per row (first round, other jobs on the
machine).

## Size of the port

- port_pre.py 14 code lines, port_post.py 35 code lines (including the 91 labels as a literal list).
- Uses lib/pil_resample.py (see vision_vit/NOTES.md).
- `NES:` changes in port_post.py: `float(scores[i]) > THRESHOLD`, and a softmax row by row (4 lines in place of 2).

## Codon gaps

- Comparison of a numpy float32 scalar with a Python float (`np.float32 > float`) does not compile (port_post.py:43).
- `np.exp` of an ndarray (or of an array-array broadcast expression) calls `cnp_exp_float32` / `cnp_exp_float64`, which
  the NES Codon ABI does not have (port_post.py:33). `np.exp(array - scalar)` compiles (a fused element loop).
- `np.full(tuple(shape_list), ...)` in lib/pil_resample.py, the same gap as vision_vit (already changed with `NES:`).
