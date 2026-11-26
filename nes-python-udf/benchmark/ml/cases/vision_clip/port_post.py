# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=openai/clip-vit-base-patch32 level=port stage=post
# The end of CLIPModel.forward (normalize, cosine similarity times logit_scale.exp()) and the model card's softmax with
# numpy instead of torch. The candidate labels, their text embeddings and logit_scale are constants in
# generated/clip_zero_shot.py (made by prepare.py).
import base64
import json

import numpy as np

from clip_zero_shot import LABELS, LOGIT_SCALE, TEXT_EMBEDS, TEXT_EMBEDS_SHAPE

labels = LABELS.split("\n")
text_embeds = np.frombuffer(base64.b64decode(TEXT_EMBEDS), dtype=np.float32).reshape(TEXT_EMBEDS_SHAPE)
text_embeds = text_embeds / np.sqrt((text_embeds * text_embeds).sum(axis=1, keepdims=True))


def post(data):
    image_embeds = np.frombuffer(data, dtype=np.float32)
    image_embeds = image_embeds / np.sqrt((image_embeds * image_embeds).sum())
    logits = text_embeds @ image_embeds * np.float32(np.exp(LOGIT_SCALE))
    exp = np.exp(logits - logits.max())
    probs = exp / exp.sum()
    scores = {labels[i]: float(probs[i]) for i in range(len(labels))}
    return json.dumps({"label": labels[int(probs.argmax())], "scores": scores})
