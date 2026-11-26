# codon-fuzz: entry=post args=INT64,INT64,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: f32 rtol=1e-5 atol=1e-5
# ml-case: model=depth-anything/Depth-Anything-V2-Small-hf level=verbatim stage=post
# Source: model card (https://huggingface.co/depth-anything/Depth-Anything-V2-Small-hf), "How to use", model and processor
# classes:
#   predicted_depth = outputs.predicted_depth
#   # interpolate to original size
#   prediction = torch.nn.functional.interpolate(
#       predicted_depth.unsqueeze(1),
#       size=image.size[::-1],
#       mode="bicubic",
#       align_corners=False,
#   )
# (the depth-estimation pipeline does the same in DPTImageProcessor.post_process_depth_estimation).
# Wrapper: the arguments are the original image size (width, height) and predicted_depth [1, 518, 518] as float32 bytes.
# The result is the prediction [height, width] as float32 bytes (the pipeline's "predicted_depth").
import torch


def post(width, height, data):
    predicted_depth = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, 518, 518)  # Wrapper
    prediction = torch.nn.functional.interpolate(
        predicted_depth.unsqueeze(1),
        size=(height, width),  # Wrapper: image.size[::-1]
        mode="bicubic",
        align_corners=False,
    )
    return prediction.numpy().tobytes()  # Wrapper
