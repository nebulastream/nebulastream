# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=microsoft/wavlm-base-plus-sv level=verbatim stage=post
# Source: model card (https://huggingface.co/microsoft/wavlm-base-plus-sv), "Speaker Verification":
#   embeddings = model(**inputs).embeddings
#   embeddings = torch.nn.functional.normalize(embeddings, dim=-1).cpu()
#   cosine_sim = torch.nn.CosineSimilarity(dim=-1)
#   similarity = cosine_sim(embeddings[0], embeddings[1])
#   threshold = 0.86  # the optimal threshold is dataset-dependent
#   if similarity < threshold:
#       print("Speakers are not the same!")
# Wrapper: the x-vector embeddings [1, 512] of the input clip (the model output "embeddings"; the post does not need the
# output "logits") arrive as float32 bytes. The card compares a pair of clips; here the first clip of the pair is a
# stored reference speaker: its embeddings (not normalized) are a global in a generated module
# (generated/speaker_wavlm_reference.py, made by prepare.py from one full reference clip). The result is the similarity
# and the decision as JSON.
import json

import torch
from speaker_wavlm_reference import REFERENCE_EMBEDDINGS  # Wrapper

reference = torch.tensor([REFERENCE_EMBEDDINGS], dtype=torch.float32)  # Wrapper: model(**inputs).embeddings of the reference clip

cosine_sim = torch.nn.CosineSimilarity(dim=-1)
threshold = 0.86  # the optimal threshold is dataset-dependent


def post(data):
    embeddings = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1)  # Wrapper
    embeddings = torch.cat([reference, embeddings])  # Wrapper: the pair [reference, input]
    embeddings = torch.nn.functional.normalize(embeddings, dim=-1).cpu()
    similarity = cosine_sim(embeddings[0], embeddings[1])
    same_speaker = not bool(similarity < threshold)  # Wrapper: the card's decision as a value, not a print
    return json.dumps({"similarity": similarity.item(), "same_speaker": same_speaker})  # Wrapper
