# codon-fuzz: entry=glue args=INT64,INT64,VARSIZED,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/glue.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=hustvl/yolos-tiny+microsoft/resnet-50 level=port stage=glue
# The steps of verbatim_glue.py with numpy:
# - YolosImageProcessor.post_process_object_detection(threshold=0.9) as in cases/vision_yolos/port_post.py: softmax,
#   best class without "no object", boxes to corners in pixels of the original image, threshold.
# - The K = 4 boxes with the best scores (stable, as torch.argsort(stable=True)).
# - PIL's Image.crop: the box rounded with round(), pixels outside the image are 0.
# - ConvNextImageProcessor on each crop as cases/vision_resnet50/port_pre.py, but with torchvision's uint8 resize
#   (lib/torchvision_resample.py) to match transformers 5's torchvision backend: shorter side to 256 (bicubic), center
#   crop 224, rescale, normalize, channels first.
# - Zeros for the missing crops; the result is [K, 3, 224, 224] as float32 bytes.
import base64

import numpy as np

from torchvision_resample import BICUBIC, resize

NUM_DETECTION_TOKENS = 100
NUM_LOGITS = 92  # the 91 classes and "no object"
THRESHOLD = 0.9
K = 4
SHORTEST_EDGE = 224
CROP_PCT = 0.875
RESCALE_FACTOR = 1 / 255
IMAGE_MEAN = np.array([0.485, 0.456, 0.406], dtype=np.float32)
IMAGE_STD = np.array([0.229, 0.224, 0.225], dtype=np.float32)


def detect(width, height, data):
    """The boxes of post_process_object_detection as (score, box) in pixels of the original image, best score first."""
    output = np.frombuffer(data, dtype=np.float32).reshape(NUM_DETECTION_TOKENS, NUM_LOGITS + 4)
    center_x, center_y, box_width, box_height = output[:, -4], output[:, -3], output[:, -2], output[:, -1]
    boxes = np.stack([center_x - 0.5 * box_width, center_y - 0.5 * box_height,
                      center_x + 0.5 * box_width, center_y + 0.5 * box_height], axis=1)
    boxes = boxes * np.array([width, height, width, height], dtype=np.float32)
    detections = []
    for i in range(NUM_DETECTION_TOKENS):
        logits = output[i, :NUM_LOGITS]
        exp = np.exp(logits - logits.max())
        prob = exp / exp.sum()
        score = float(prob[:-1].max())
        if score > THRESHOLD:
            detections.append((score, [float(v) for v in boxes[i]]))
    detections.sort(key=lambda detection: -detection[0])
    return detections


def crop(image, box):
    """PIL's Image.crop(box): the box rounded to whole pixels, pixels outside the image are 0."""
    left, top, right, bottom = [int(round(v)) for v in box]
    height, width = image.shape[0], image.shape[1]
    result = np.zeros((bottom - top, right - left, 3), dtype=np.uint8)
    x0, y0, x1, y1 = max(left, 0), max(top, 0), min(right, width), min(bottom, height)
    if x0 < x1 and y0 < y1:
        result[y0 - top:y1 - top, x0 - left:x1 - left, :] = image[y0:y1, x0:x1, :]
    return result


def resnet_pre(image):
    """ConvNextImageProcessor (microsoft/resnet-50) on one uint8 image: [3, 224, 224] float32."""
    height, width = image.shape[0], image.shape[1]
    resize_shortest_edge = int(SHORTEST_EDGE / CROP_PCT)
    if width <= height:
        new_width, new_height = resize_shortest_edge, int(resize_shortest_edge * height / width)
    else:
        new_width, new_height = int(resize_shortest_edge * width / height), resize_shortest_edge
    image = resize(image, new_width, new_height, BICUBIC)
    top = (new_height - SHORTEST_EDGE) // 2
    left = (new_width - SHORTEST_EDGE) // 2
    image = image[top:top + SHORTEST_EDGE, left:left + SHORTEST_EDGE, :]
    image = image.astype(np.float32) * np.float32(RESCALE_FACTOR)
    image = (image - IMAGE_MEAN) / IMAGE_STD
    return image.transpose(2, 0, 1)


def glue(width, height, data, output):
    image = np.frombuffer(base64.b64decode(data), dtype=np.uint8).reshape(height, width, 3)
    pixel_values = np.zeros((K, 3, SHORTEST_EDGE, SHORTEST_EDGE), dtype=np.float32)
    for k, (score, box) in enumerate(detect(width, height, output)[:K]):
        pixel_values[k] = resnet_pre(crop(image, box))
    return pixel_values.tobytes()
