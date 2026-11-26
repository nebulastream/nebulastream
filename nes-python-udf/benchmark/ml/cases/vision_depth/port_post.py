# codon-fuzz: entry=post args=INT64,INT64,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: f32 rtol=1e-5 atol=1e-5
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/lib
# ml-case: model=depth-anything/Depth-Anything-V2-Small-hf level=port stage=post
# The model card's interpolation of predicted_depth to the image size (F.interpolate, bicubic, align_corners=False) with
# numpy (lib/torch_interpolate.py). The result is the depth map [height, width] as float32 bytes.
import numpy as np

from torch_interpolate import BICUBIC, interpolate

DEPTH_SIZE = 518


def post(width, height, data):
    predicted_depth = np.frombuffer(data, dtype=np.float32).reshape(1, 1, DEPTH_SIZE, DEPTH_SIZE)
    prediction = interpolate(predicted_depth, height, width, BICUBIC)
    return prediction.tobytes()
