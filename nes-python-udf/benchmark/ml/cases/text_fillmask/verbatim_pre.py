# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=google-bert/bert-base-uncased level=verbatim stage=pre
# Source: model card (https://huggingface.co/google-bert/bert-base-uncased), "How to use":
#   unmasker = pipeline('fill-mask', model='bert-base-uncased'); unmasker("Hello I'm a [MASK] model.")
# and the fill-mask pipeline's preprocess() (transformers 5.24.1, pipelines/fill_mask.py):
#   model_inputs = self.tokenizer(inputs, return_tensors=return_tensors, **tokenizer_kwargs)
#   self.ensure_exactly_one_mask_token(model_inputs)
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 64 (the pipeline does not pad)
# and input_ids and attention_mask are concatenated as float32 bytes (the exported model casts them back).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("google-bert/bert-base-uncased")

MAX_LENGTH = 64  # Wrapper


def pre(text):
    model_inputs = tokenizer(text, return_tensors="np", padding="max_length", max_length=MAX_LENGTH, truncation=True)
    # ensure_exactly_one_mask_token() for one input
    numel = np.prod(np.nonzero(model_inputs["input_ids"] == tokenizer.mask_token_id)[0].shape)
    if numel < 1:
        raise ValueError(f"No mask_token ({tokenizer.mask_token}) found on the input")
    # Wrapper: one float32 tensor
    return np.concatenate([model_inputs["input_ids"][0], model_inputs["attention_mask"][0]]).astype(np.float32).tobytes()
