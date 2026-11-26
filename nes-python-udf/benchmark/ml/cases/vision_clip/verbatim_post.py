# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=openai/clip-vit-base-patch32 level=verbatim stage=post
# Source: model card (https://huggingface.co/openai/clip-vit-base-patch32), "Use with Transformers":
#   outputs = model(**inputs)
#   logits_per_image = outputs.logits_per_image # this is the image-text similarity score
#   probs = logits_per_image.softmax(dim=1) # we can take the softmax to get the label probabilities
# The model in NES is only the image tower (get_image_features). logits_per_image is the end of CLIPModel.forward
# (transformers/models/clip/modeling_clip.py): normalize both embeddings, matmul, times logit_scale.exp().
# Wrapper: the text embeddings of the candidate labels and logit_scale are constants (generated/clip_zero_shot.py, made by
# prepare.py with model.get_text_features); the image embedding [1, 512] arrives as float32 bytes; the result is JSON.
import base64
import json

import torch
from clip_zero_shot import LABELS, LOGIT_SCALE, TEXT_EMBEDS, TEXT_EMBEDS_SHAPE  # Wrapper
from transformers.models.clip.modeling_clip import _get_vector_norm

labels = LABELS.split("\n")  # Wrapper
text_features = torch.frombuffer(bytearray(base64.b64decode(TEXT_EMBEDS)), dtype=torch.float32).reshape(TEXT_EMBEDS_SHAPE)  # Wrapper
logit_scale = torch.tensor(LOGIT_SCALE)  # Wrapper: model.logit_scale


def post(data):
    image_embeds = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    text_embeds = text_features  # Wrapper

    # normalized features
    image_embeds = image_embeds / _get_vector_norm(image_embeds)
    text_embeds = text_embeds / _get_vector_norm(text_embeds)

    # cosine similarity as logits
    logits_per_text = torch.matmul(text_embeds, image_embeds.t())
    logits_per_text = logits_per_text * logit_scale.exp()

    logits_per_image = logits_per_text.t()
    probs = logits_per_image.softmax(dim=1)
    scores = probs[0].tolist()  # Wrapper
    return json.dumps({"label": labels[int(probs.argmax())], "scores": dict(zip(labels, scores))})  # Wrapper
