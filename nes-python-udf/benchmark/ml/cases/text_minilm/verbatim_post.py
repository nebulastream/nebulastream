# codon-fuzz: entry=post args=BYTES,BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-compare: json rtol=1e-5 atol=1e-6
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=sentence-transformers/all-MiniLM-L6-v2 level=verbatim stage=post
# Source: model card (https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2), "Usage (HuggingFace Transformers)":
#   mean_pooling(model_output, encoded_input['attention_mask']) (copied unchanged below), then
#   F.normalize(sentence_embeddings, p=2, dim=1).
# Wrapper: the post UDF takes the model output last_hidden_state ([1, L, 384] float32 bytes for the L unpadded tokens) and
# the attention_mask (the model input field, int64 bytes, passed through MODEL_INFERENCE). The result is the normalised
# sentence embedding as a JSON list of 384 floats.
import json

import torch
import torch.nn.functional as F


#Mean Pooling - Take attention mask into account for correct averaging
def mean_pooling(model_output, attention_mask):
    token_embeddings = model_output[0] #First element of model_output contains all token embeddings
    input_mask_expanded = attention_mask.unsqueeze(-1).expand(token_embeddings.size()).float()
    return torch.sum(token_embeddings * input_mask_expanded, 1) / torch.clamp(input_mask_expanded.sum(1), min=1e-9)


def post(last_hidden_state, attention_mask):
    attention_mask = torch.frombuffer(bytearray(attention_mask), dtype=torch.int64).reshape(1, -1)  # Wrapper
    token_embeddings = torch.frombuffer(bytearray(last_hidden_state), dtype=torch.float32)  # Wrapper
    model_output = (token_embeddings.reshape(1, attention_mask.shape[1], -1),)  # Wrapper: the model output tuple

    # Perform pooling
    sentence_embeddings = mean_pooling(model_output, attention_mask)

    # Normalize embeddings
    sentence_embeddings = F.normalize(sentence_embeddings, p=2, dim=1)
    return json.dumps(sentence_embeddings[0].tolist())  # Wrapper
