# chain_detect_classify: hustvl/yolos-tiny, then microsoft/resnet-50 on the crops

Two models chained with Python. YOLOS detects objects. The glue crops the K = 4 boxes with the best scores from the
original image. ResNet-50 classifies the crops (ImageNet). The post gives one entry for each box: the YOLOS label, score
and box, and the ResNet label and score of its crop.

Pattern: fan-out with a fixed K. NES has no operator that makes several rows from one row. Thus the glue puts the crops
into one tensor, and model B contains a batch of K. Missing crops are zeros. The post drops them.

Input: raw RGB pixels `[width, height, base64]`, the 9 test images of `tools/mlvision.py`. 8 images contain objects that
YOLOS finds (threshold 0.9 at 512x512). coco-39769-tiny (20x15) has no detections; it tests the "no crop" path.

## Stages and query

```
pre(width, height, pixels)                      -> pixel_values [1, 3, 512, 512]       (= vision_yolos pre)
MODEL_INFERENCE(yolos)                          -> detections [1, 100, 96]             (model_a.onnx)
glue(width, height, pixels, detections)         -> crops [1, 4 * 3 * 224 * 224]        (Python between the models)
MODEL_INFERENCE(resnet)                         -> logits [1, 4 * 1000]                (model_b.onnx)
post(width, height, detections, logits)         -> JSON list of objects
```

In `query.test`, the raw pixels pass through the first MODEL_INFERENCE to the glue. `detections` passes through the
second MODEL_INFERENCE to the post. The post does the detection step of the glue again (threshold, best K, sort). Thus it
knows which crop belongs to which box and how many crops are real. No count goes into the tensor. MODEL_INFERENCE keeps
all input fields, so the pass-through needs only the field lists of the subqueries:

```sql
SELECT format_objects(ASSERT_NOT_NULL(classify_post(width, height, detections, logits))) AS objects
FROM MODEL_INFERENCE(resnet, (
    SELECT width, height, detections, ASSERT_NOT_NULL(crop_glue(width, height, pixels, detections)) AS crops
    FROM MODEL_INFERENCE(yolos, (
        SELECT width, height, pixels, ASSERT_NOT_NULL(detect_pre(width, height, pixels)) AS pixel_values FROM images))))
```

- `pixels` is the raw base64 text (VARSIZED, no FROM_BASE64), as in the vision cases of the e2e bench.
- `detections` and `logits` go to the UDFs as `VARSIZED NOT NULL BYTES`.
- `format_objects` is an inline Codon UDF in the test. It rounds the scores to 2 digits and the boxes to whole pixels.
  Thus the result does not depend on the last bits of OpenVINO.

Run (from the repository; `--data` is the cases directory, because the test attaches `chain_detect_classify/query.csv`):

```
ML=nes-python-udf/benchmark/ml
<build>/nes-systests/systest/systest -t $ML/cases/chain_detect_classify/query.test \
  --udf-import-path $ML/cases/chain_detect_classify --udf-import-path $ML/lib --udf-import-path $ML/generated --data $ML/cases \
  --workingDir /tmp/ch2-systest/work -c nes-python-udf/benchmark/harness/single-node.yaml -- \
  --worker.query_engine.number_of_worker_threads=1 --worker.python_udf.venv=/data-ssd/lukas/nes-ml-venv-314
```

Result: PASSED (4 rows: coco-39769, coco-139, coco-724, coco-785). The query took 7.8 s, plus about 44 s to compile the
4 Codon UDFs (16.4 s, 15.7 s, 9.4 s, 2.4 s). The expected rows are in `expected/query.jsonl` (the port chain with
onnxruntime, made by prepare.py). Nested MODEL_INFERENCE with UDFs in the subqueries works. No NES limit was found.

Rounding margin: in the 4 query rows, 3 box coordinates are within 0.05 of a .5 boundary (coco-39769: 88.47 and 59.45;
coco-785: 140.45). OpenVINO gave the same rounded values. If another backend gives a different value, the box
rounding is the first thing to look at.

## Models

- `model_a.onnx`: YOLOS-tiny with the wrapper of `cases/vision_yolos/prepare.py` (imported: `SingleTensor`,
  `load_model`). Input [1, 3, 512, 512], output [1, 100, 96] (logits 92 and boxes 4, concatenated). 26 MB.
- `model_b.onnx`: ResNet-50 with a batch of K inside (`ResNetBatch` in prepare.py, as in `cases/text_zeroshot`):
  input [1, 4 * 3 * 224 * 224] = [1, 602112], reshaped to [4, 3, 224, 224]; output logits [4, 1000] reshaped to
  [1, 4000]. 102 MB.
- ONNX (onnxruntime) against torch: model A max abs diff 9.4e-4 (as vision_yolos), model B 9.1e-5.
- onnxruntime, 1 thread, on a loaded machine: model A about 550 ms per call, model B about 530 ms per call (4 crops;
  vision_resnet50 has about 135 ms for 1 image). Model B always runs 4 crops, also for images with fewer objects.

## Row sizes for NES

- Source row: width, height, base64 of the raw pixels. With images of at most 320x320 that is up to 410 KB (the 4 rows of
  query.csv: 307 KB and 273 KB). The pixels go through the first MODEL_INFERENCE to the glue.
- Model A input: 3 MB (512 * 512 * 3 float32). Model A output: 38 KB, which goes through to the post.
- Model B input: [1, 4 * 150528] float32 = 2.4 MB per row (also when there are fewer crops). Model B output: 16 KB.
- In each row, the glue gets about 450 KB (pixels and detections). Between the two models, a row holds about 2.9 MB
  (pixels, detections, crops).

## Pre, glue, post

- Pre: the same files as `cases/vision_yolos` (verbatim_pre.py, port_pre.py; copied, only the header has an extra line).
  The image is stretched to 512x512 (see vision_yolos/NOTES.md).
- Verbatim glue: the code that a user writes between the two model cards. It uses the YOLOS model card's
  `post_process_object_detection(threshold=0.9, target_sizes=...)`, then `results["scores"].argsort(descending=True,
  stable=True)[:K]`, then `image.crop(box)` (PIL) of each box from the original image. Then it calls the ResNet processor
  (`AutoImageProcessor.from_pretrained("microsoft/resnet-50")`) on the list of crops (one batch). The missing crops are
  `torch.zeros`. The `# Wrapper` lines decode the arguments and give the tensor as bytes.
- Port glue: numpy. The detection step is the same as in vision_yolos/port_post.py. The best K come from Python's stable
  sort. `crop()` is PIL's `Image.crop`: `round()` of the box, and pixels outside the image are 0 (YOLOS boxes can go
  past the edge). `resnet_pre()` is cases/vision_resnet50/port_pre.py, but uses `lib/torchvision_resample.py` in place of
  `lib/pil_resample.py`. The torchvision bicubic resize is the resize of transformers 5's processor. With pil_resample,
  vision_resnet50's port is 0.035 off. With torchvision_resample, the glue matches within float32 rounding. The crops
  are small (the vase in coco-139 is 8x9 px), so most crops are upsampled to a shorter side of 256.
- Verbatim post: the detection step again. Then, for each real crop, the ResNet model card's `logits.argmax(-1)` and
  `id2label`, and the softmax score of that label (as the image-classification pipeline gives it). The YOLOS labels come
  from `AutoConfig` (as vision_yolos). The ResNet labels are a global from `generated/labels_vit_imagenet.py` (as
  vision_resnet50).
- Port post: numpy. It has the YOLOS label list as a literal (as vision_yolos), `labels_vit_imagenet`, and a softmax
  for each crop.
- The detection step is in both port_glue.py and port_post.py (about 15 lines). Each UDF is one file, and a user writes
  it like this.

## Agreement (prepare.py)

- Reference: the model card code with torch (YOLOS at 512x512, post_process, PIL crops), and
  `pipeline("image-classification", model="microsoft/resnet-50")` on each crop. Pre + ONNX A + verbatim glue + ONNX B +
  verbatim post agrees on 9 of 9 images: the same labels and classes, box diff <= 0.05 px, score diff <= 2e-3.
- Port pre against verbatim pre: max abs diff 4.8e-7.
- Port glue against verbatim glue (same model A output): max abs diff 4.8e-7.
- Port post against verbatim post: same labels, max abs diff 8.3e-7.
- Port chain (port pre + ONNX A + port glue + ONNX B + port post) against the verbatim chain: same objects on 9 of 9.
- The ImageNet classes of the crops are often unrelated (a remote is an "abacus", the skis are a "container ship"):
  ImageNet has no class for many COCO objects. The animals, the teddy bears and the stop sign are good.

## codon_diff

Tolerances: pre and glue `f32 rtol=0 atol=1e-6`. Post: `json rtol=1e-5 atol=1e-4` (pixel boxes, as vision_yolos).

| UDF | Status | First error line |
|---|---|---|
| verbatim_pre.py | reject | no module named 'PIL' (verbatim_pre.py:20) |
| verbatim_glue.py | reject | no module named 'PIL' (verbatim_glue.py:23) |
| verbatim_post.py | reject | no module named 'transformers' (verbatim_post.py:26) |
| port_pre.py | ok | |
| port_glue.py | ok | (after one change, see below) |
| port_post.py | ok | (after one change, see below) |

Codon timing (codon_diff runner): port_pre 91 ms per row, port_glue 255 ms per row (up to 4 bicubic resizes to 256 on
the short side), port_post 1.4 ms per row. Compile 15 s, 21 s, 15 s.

## Codon gaps

- The first version of `detect()` computed the box for each detection: `center_x, center_y, box_width, box_height =
  output[i, -4:]` and then `center_x - 0.5 * box_width`. Codon rejects this: `unsupported operand type(s) for *: 'float'
  and 'float32'`. This is the known gap "numpy float32 scalar with a Python float" (FINDINGS.md, vision_yolos). The port
  now computes all boxes with array operations, as vision_yolos/port_post.py does. This is also natural numpy code.
  No new repro.
- The softmax is computed for each row (`np.exp(array - scalar)`), as in vision_yolos. The reason is that `np.exp` of a
  2-D broadcast expression needs `cnp_exp_float32`.
- No other gaps. `round()` in `crop()` has Python semantics in the fork (since E127). Slice assignment into the zero crop,
  tuple unpacking in `enumerate`, and `list.sort(key=lambda ...)` compile.

## The fan-out as a table-valued UDF (query_tvf.test)

Since NES has table-valued UDFs (`CREATE FUNCTION ... RETURNS TABLE`, called in FROM), the chain needs no fixed K:

```sql
SELECT width, label, rounded(score) AS score, box, top_class(logits) AS class
FROM MODEL_INFERENCE(resnet, (SELECT * FROM split_boxes((
    SELECT width, height, pixels, detections
    FROM MODEL_INFERENCE(yolos, (SELECT width, height, pixels, ASSERT_NOT_NULL(detect_pre(width, height, pixels)) AS pixel_values FROM images))))))
```

- `split_boxes` (port_split.py) yields one record per detection (threshold 0.9, all of them): YOLOS label, score, box and
  the crop prepared for ResNet-50. It reuses `detect` (port_post.py), `crop` and `resnet_pre` (port_glue.py).
- ResNet-50 is the single-image model of cases/vision_resnet50 ([1, 3, 224, 224]), one call per object: no zero padding,
  no second detection step in the post, no upper limit.
- Result on the four images of query.csv: ten records, one per object. The nine objects of query.test have the same labels,
  boxes, ResNet classes and scores; the tenth is the vase of the living room (score 0.93), the fifth object there, which
  query.test leaves out (K = 4). Each object is a record of its own, so a query can filter or aggregate per object.
- Run it as query.test, with query_tvf.test.
