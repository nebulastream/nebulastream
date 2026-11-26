# codon-fuzz: entry=pre args=VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# ml-case: model=MoritzLaurer/deberta-v3-base-zeroshot-v2.0 level=verbatim stage=pre
# Source: model card (https://huggingface.co/MoritzLaurer/deberta-v3-base-zeroshot-v2.0), "How to use the models":
# hypothesis_template = "This text is about {}", classes_verbalized = [...], and the zero-shot-classification pipeline
# that it calls (transformers 5.24.1, pipelines/zero_shot_classification.py): preprocess() makes the (sequence,
# hypothesis) pairs with ZeroShotClassificationArgumentHandler, _parse_and_tokenize() calls
# tokenizer(sequence_pairs, add_special_tokens=True, return_tensors="pt", padding=True, truncation=ONLY_FIRST).
# Wrapper: MODEL_INFERENCE is one call per tuple, so all pairs go to the model as one batch of fixed size
# [len(classes_verbalized), 256]: the pipeline tokenizes one pair per model call; here the pairs are tokenized together,
# padded to 128 (padding="max_length"), and input_ids and attention_mask are concatenated as float32 bytes (the exported
# model casts them back). token_type_ids are left out: the model has type_vocab_size 0 and does not use them.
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
        padding="max_length",  # Wrapper: was True
        max_length=MAX_LENGTH,  # Wrapper
        truncation="only_first",
    )
    # Wrapper: one float32 tensor
    return np.concatenate([inputs["input_ids"], inputs["attention_mask"]], axis=1).astype(np.float32).tobytes()
