# vision_detr: facebook/detr-resnet-50

COCO object detection (DETR: ResNet-50 backbone and a transformer, 41M parameters; 91 labels and "no object", 100 object
queries). Input: raw RGB pixels `[width, height, base64]`, the 9 test images of `tools/mlvision.py`. The model card loads
`revision="no_timm"` (the backbone without timm); the case does the same.

## Export

- Fixed input size: fit into 800x800, padded to 800x800. The processor's default (shorter side 800, longer side at most
  1333, then pad to the largest image of the batch) gives a shape that depends on the aspect ratio: 320x240 gives
  1066x800, 240x320 gives 800x1066. NES needs one fixed shape. Choices: (1) stretch to a fixed size (as vision_yolos),
  (2) pad to a canvas that holds the default size of every aspect ratio (1333x1333 in general, 1066x1066 for the test
  images: about 2 times the time of 800x800), (3) resize so that the image fits into a fixed canvas, keep the aspect
  ratio, pad. The case uses (3), with the processor's own options: `size={"max_height": 800, "max_width": 800}`,
  `pad_size={"height": 800, "width": 800}`. Unlike YOLOS, DETR takes a `pixel_mask`, and the model predicts the boxes
  relative to the image without the padding (as in training), so the model card's `target_sizes` (original size) stay
  correct. The cost: a 4:3 image gets a shorter side of 600 instead of 800.
- Stock export (as optimum exports object-detection models; no wrapper for NES): inputs `pixel_values` float32
  [batch, 3, 800, 800] and `pixel_mask` int64 [batch, 800, 800], outputs `logits` float32 [batch, 100, 92] and
  `pred_boxes` float32 [batch, 100, 4]. Dynamic batch only: the image size stays fixed, because a dynamic size is two
  dynamic dimensions (height and width) per input and NES allows one. The model also returns `last_hidden_state` and
  `encoder_last_hidden_state`; as optimum's export, the ONNX model keeps only `logits` and `pred_boxes`
  (`onnx.utils.extract_model` after the export). The second output dimension has a symbolic name in the export; it is
  always 100. Opset 17, TorchScript exporter.
- Removed: the `SingleTensor` wrapper (pixel_mask as a float 4th channel of one [1, 4, 800, 800] input, split and cast in
  the model; logits and pred_boxes concatenated into one [1, 100, 96] output) and the split in the post UDFs.
- model.json: `pixel_values = pre($0, $1, $2)`, `pixel_mask = mask($0, $1, $2)`, outputs `logits, pred_boxes`,
  `post($0, $1, logits, pred_boxes)`.
- model.onnx: 167 MB. ONNX (onnxruntime) against a fresh torch model: max abs diff 2.5e-4 over both outputs.
- onnxruntime, 1 thread: 2.2 s per call with the stock export; before, 2.3 to 2.9 s per call at 800x800 (2.3 s on an idle machine, 2.9 s in prepare.py with other jobs
  on the machine). Measured with the same export: 640x640 1.3 s, 512x512 0.84 s. 800 is below the limit of about 3 s and
  is the processor's own shorter side, so the case keeps 800. For a smaller size, change `SIZE`/`PAD_SIZE` in
  verbatim_pre.py, `SIZE` in port_pre.py and `SHAPE` in prepare.py.

## Pre and post

- pre: `DetrImageProcessor` (torchvision backend): resize to fit into 800x800 (bilinear, antialiased, on uint8; size
  truncated, `get_image_size_for_max_height_width`), rescale 1/255, normalize (ImageNet mean, std), pad with zeros at the
  bottom and right. `pre()` gives `pixel_values` (float32 bytes). The port uses lib/torchvision_resample.py.
- mask: `mask(width, height, data)` gives `pixel_mask` [1, 800, 800] (int64 bytes: 1 for image pixels, 0 for padding).
  The verbatim mask calls the processor on the image and returns its `pixel_mask` (the processor runs a second time;
  the image processor gives both tensors in one call, but a NES function returns one field). The port computes it from
  the width and height only (the same truncated resize size as `pre()`), and does not read `data`.
- post: the model card's `post_process_object_detection(outputs, target_sizes=target_sizes, threshold=0.9)` and
  `config.id2label`. Result: JSON list of `{"label", "score", "box": [xmin, ymin, xmax, ymax]}` (the printed detections
  without the rounding). In the port, id2label comes from `generated/labels_detr_coco.py` (made by prepare.py); the port
  post is the same code as vision_yolos/port_post.py (same post-processing).
- Post UDF arguments: `INT64, INT64, BYTES, BYTES` (original width, height, logits, pred_boxes). Rows of
  inputs/post.jsonl: `[width, height, {"b64": logits}, {"b64": pred_boxes}]`. In e2e the post takes the width and height
  of the pre source (`$0`, `$1` in model.json), as vision_yolos.
- The model inputs are 12.8 MB per tuple: pixel_values 7.7 MB (3 x 800 x 800 float32) and pixel_mask 5.1 MB
  (800 x 800 int64; before, the mask was a float32 channel of 2.6 MB).

## Agreement

- Model card code (default size) against pre (fit into 800x800, padded) + ONNX + verbatim post. Two detections match if
  they have the same label and an IoU of at least 0.5. The detections match on 8 of 9 images. coco-139 (a cluttered
  living room) differs: the model card finds 12 objects, 800x800 finds 15 (one more chair, tv and two more vases, one
  refrigerator less). The cause is the smaller scale (shorter side 600 instead of 800), not the UDFs. The cats image
  gives the model card's 5 detections (2 cats, couch, 2 remotes).
- Port pre against verbatim pre: max abs diff 4.8e-7 (the torchvision resize is exact). Port mask equal to the verbatim
  mask on 9 of 9 images.
- Port post against verbatim post: same labels, max abs diff 2.4e-7.
- Port pre + ONNX + port post: the same detections as pre + ONNX + verbatim post on 9 of 9 images.

## CPython time per call (1 torch thread, 9 test images)

| UDF | ms per call |
|---|---|
| verbatim_pre | 27 |
| port_pre | 80 |

## codon_diff

Tolerances: pre `f32 rtol=0 atol=1e-6`. Post: `json rtol=1e-5 atol=1e-4` (as vision_yolos; boxes in pixels).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:23) |
| verbatim_post.py | reject | no module named 'transformers' (verbatim_post.py:20) |
| port_pre.py | ok | |
| port_post.py | ok | (with the two `NES:` changes of vision_yolos) |

`port_pre.mask` (not a codon_diff entry) checked with a separate Codon wrapper: ok, equal to CPython.

Codon timing (codon_diff runner, first round): port_pre 664 ms per row (373 ms after the stock export, which writes 3
channels instead of 4; other jobs on the machine) (CPython port 80 ms), port_post 1.4 ms per row,
compile 15 to 18 s. The pre resizes to 800x600 and writes 10 MB per row; Codon is 8 times slower than CPython with numpy
here (numpy advanced indexing in the resize, see `repros/perf_numpy_resample_ops.py`).

## Size of the port

- port_pre.py 24 code lines (with `mask()` and the shared `resized_size()`), port_post.py 31 code lines.
- Uses lib/torchvision_resample.py.
- `NES:` changes in port_post.py: `float(scores[i]) > THRESHOLD`, and a softmax row by row (as vision_yolos).

## Codon gaps

- The same as vision_yolos (`np.float32 > float`, `np.exp` of an ndarray); no new ones.
