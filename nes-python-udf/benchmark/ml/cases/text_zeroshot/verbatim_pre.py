# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=verbatim stage=pre
# Source: model card (https://huggingface.co/MoritzLaurer/deberta-v3-base-zeroshot-v2.0), "How to use the models":
# hypothesis_template = "This text is about {}", classes_verbalized = [...], and the zero-shot-classification pipeline
# that it calls (transformers 5.24.1, pipelines/zero_shot_classification.py): preprocess() makes the (sequence,
# hypothesis) pairs with ZeroShotClassificationArgumentHandler, _parse_and_tokenize() calls
# tokenizer(sequence_pairs, add_special_tokens=True, return_tensors="pt", padding=True, truncation=ONLY_FIRST).
# Wrapper: MODEL_INFERENCE is one call per tuple, so all pairs of one text go to the model in one call, as input_ids and
# attention_mask [1, len(classes_verbalized), sequence] (int64, the sequence length dynamic; the export's small wrapper
# makes the pairs the model's batch). The pipeline tokenizes one pair per model call; here the pairs are tokenized
# together, padded to the longest pair (padding=True), truncated to 128 tokens (the case's limit; the tokenizer's
# model_max_length is 512). pre gives the input_ids as int64 bytes, mask() the attention_mask. token_type_ids are left
# out: the model has type_vocab_size 0 and does not use them.
import numpy as np
from transformers import AutoTokenizer
from transformers.pipelines.zero_shot_classification import ZeroShotClassificationArgumentHandler

hypothesis_template = "This text is about {}"
classes_verbalized = ["politics", "economy", "entertainment", "environment", "sports"]

tokenizer = AutoTokenizer.from_pretrained("MoritzLaurer/deberta-v3-base-zeroshot-v2.0")
args_parser = ZeroShotClassificationArgumentHandler()

MAX_LENGTH = 128  # Wrapper


def pre(text):
    sequence_pairs, sequences = args_parser(text, classes_verbalized, hypothesis_template)
    inputs = tokenizer(
        sequence_pairs,
        add_special_tokens=True,
        return_tensors="np",  # Wrapper: was "pt"
        padding=True,
        max_length=MAX_LENGTH,  # Wrapper
        truncation="only_first",
    )
    return inputs["input_ids"].tobytes()  # Wrapper: the input_ids as int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of the tokenizer call: 1 for each id that is not padding
    return (np.frombuffer(input_ids, dtype=np.int64) != tokenizer.pad_token_id).astype(np.int64).tobytes()
