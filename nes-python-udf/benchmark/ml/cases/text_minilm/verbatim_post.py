# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=verbatim stage=post
# Source: model card (https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2), "Usage (HuggingFace Transformers)":
#   mean_pooling(model_output, attention_mask) (copied unchanged below), then F.normalize(sentence_embeddings, p=2, dim=1).
# Wrapper: mean pooling needs the attention mask, but MODEL_INFERENCE has one output tensor. The exported model appends the
# attention mask as one more channel to the token embeddings: the output is [1, 128, 385] float32 (384 embedding values and
# the mask per token). The result is the normalised sentence embedding as a JSON list of 384 floats.
import json

import torch
import torch.nn.functional as F

MAX_LENGTH = 128  # Wrapper
HIDDEN = 384  # Wrapper


#Mean Pooling - Take attention mask into account for correct averaging
def mean_pooling(model_output, attention_mask):
    token_embeddings = model_output[0] #First element of model_output contains all token embeddings
    input_mask_expanded = attention_mask.unsqueeze(-1).expand(token_embeddings.size()).float()
    return torch.sum(token_embeddings * input_mask_expanded, 1) / torch.clamp(input_mask_expanded.sum(1), min=1e-9)


def post(data):
    output = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, MAX_LENGTH, HIDDEN + 1)  # Wrapper
    model_output, attention_mask = (output[:, :, :HIDDEN],), output[:, :, HIDDEN]  # Wrapper: split embeddings and mask

    # Perform pooling
    sentence_embeddings = mean_pooling(model_output, attention_mask)

    # Normalize embeddings
    sentence_embeddings = F.normalize(sentence_embeddings, p=2, dim=1)
    return json.dumps(sentence_embeddings[0].tolist())  # Wrapper
