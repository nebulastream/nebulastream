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
- MODEL_INFERENCE has one input: the pre gives `pixel_values` (3 channels) and `pixel_mask` as a 4th channel (float
  0/1). The export wrapper splits them (`x[:, :3]`, `x[:, 3].to(int64)`). One output: `torch.cat([logits [1, 100, 92],
  pred_boxes [1, 100, 4]], dim=-1)` = [1, 100, 96]. The post UDFs split it (`# Wrapper` lines). Opset 17, TorchScript
  exporter.
- model.onnx: 167 MB. ONNX (onnxruntime) against a fresh torch model: max abs diff 3.7e-4.
- onnxruntime, 1 thread: 2.3 to 2.9 s per call at 800x800 (2.3 s on an idle machine, 2.9 s in prepare.py with other jobs
  on the machine). Measured with the same export: 640x640 1.3 s, 512x512 0.84 s. 800 is below the limit of about 3 s and
  is the processor's own shorter side, so the case keeps 800. For a smaller size, change `SIZE`/`PAD_SIZE` in
  verbatim_pre.py, `SIZE` in port_pre.py and `SHAPE` in prepare.py.

## Pre and post

- pre: `DetrImageProcessor` (torchvision backend): resize to fit into 800x800 (bilinear, antialiased, on uint8; size
  truncated, `get_image_size_for_max_height_width`), rescale 1/255, normalize (ImageNet mean, std), pad with zeros at the
  bottom and right, pixel mask. The port uses lib/torchvision_resample.py.
- post: the model card's `post_process_object_detection(outputs, target_sizes=target_sizes, threshold=0.9)` and
  `config.id2label`. Result: JSON list of `{"label", "score", "box": [xmin, ymin, xmax, ymax]}` (the printed detections
  without the rounding). In the port, id2label comes from `generated/labels_detr_coco.py` (made by prepare.py); the port
  post is the same code as vision_yolos/port_post.py (same post-processing).
- Post UDF arguments: `INT64, INT64, BYTES` (original width, height, model output). Rows of inputs/post.jsonl:
  `[width, height, {"b64": ...}]`. In e2e the post takes the width and height of the pre source, as vision_yolos.
- The model input is 10 MB per tuple (4 x 800 x 800 float32).

## Agreement

- Model card code (default size) against pre (fit into 800x800, padded) + ONNX + verbatim post. Two detections match if
  they have the same label and an IoU of at least 0.5. The detections match on 8 of 9 images. coco-139 (a cluttered
  living room) differs: the model card finds 12 objects, 800x800 finds 15 (one more chair, tv and two more vases, one
  refrigerator less). The cause is the smaller scale (shorter side 600 instead of 800), not the UDFs. The cats image
  gives the model card's 5 detections (2 cats, couch, 2 remotes).
- Port pre against verbatim pre: max abs diff 4.8e-7 (the torchvision resize is exact).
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

Codon timing (codon_diff runner, first round): port_pre 664 ms per row (CPython port 80 ms), port_post 1.4 ms per row,
compile 15 to 18 s. The pre resizes to 800x600 and writes 10 MB per row; Codon is 8 times slower than CPython with numpy
here (numpy advanced indexing in the resize, see `repros/perf_numpy_resample_ops.py`).

## Size of the port

- port_pre.py 19 code lines, port_post.py 31 code lines.
- Uses lib/torchvision_resample.py.
- `NES:` changes in port_post.py: `float(scores[i]) > THRESHOLD`, and a softmax row by row (as vision_yolos).

## Codon gaps

- The same as vision_yolos (`np.float32 > float`, `np.exp` of an ndarray); no new ones.
