# The fan-out of this chain as a table-valued UDF (CREATE FUNCTION ... RETURNS TABLE, see query_tvf.test): one row per
# detection of post_process_object_detection (threshold 0.9, best score first, all of them, no K), with the YOLOS label,
# score and box, and the crop of the box from the original pixels prepared for microsoft/resnet-50 ([1, 3, 224, 224]
# float32). The steps are those of port_glue.py and port_post.py.
import base64

import numpy as np

from port_glue import crop, resnet_pre
from port_post import detect


def split_boxes(width, height, pixels, detections):
    image = np.frombuffer(base64.b64decode(pixels), dtype=np.uint8).reshape(height, width, 3)
    for score, label, box in detect(width, height, detections):
        yield label, score, ",".join(str(round(v)) for v in box), resnet_pre(crop(image, box)).tobytes()
