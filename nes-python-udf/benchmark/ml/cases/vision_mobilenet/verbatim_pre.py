# codon-fuzz: entry=pre args=INT64,INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=timm/mobilenetv3_small_100.lamb_in1k level=verbatim stage=pre
# Source: model card (https://huggingface.co/timm/mobilenetv3_small_100.lamb_in1k), "Image Classification":
#   model = timm.create_model('mobilenetv3_small_100.lamb_in1k', pretrained=True); model = model.eval()
#   data_config = timm.data.resolve_model_data_config(model)
#   transforms = timm.data.create_transform(**data_config, is_training=False)
#   output = model(transforms(img).unsqueeze(0))
# The transforms: Resize(256, bicubic) of the shorter side (PIL), CenterCrop(224), ToTensor, Normalize(ImageNet mean, std).
# Wrapper: the input is raw RGB pixels (width, height, base64), the result is the model input [1, 3, 224, 224] as float32
# bytes. The model is only created for its data config, as in the model card.
import base64

import timm
from PIL import Image

model = timm.create_model('mobilenetv3_small_100.lamb_in1k', pretrained=True)
model = model.eval()

data_config = timm.data.resolve_model_data_config(model)
transforms = timm.data.create_transform(**data_config, is_training=False)


def pre(width, height, data):
    img = Image.frombytes("RGB", (width, height), base64.b64decode(data))  # Wrapper
    return transforms(img).unsqueeze(0).numpy().tobytes()  # Wrapper: .numpy().tobytes()
