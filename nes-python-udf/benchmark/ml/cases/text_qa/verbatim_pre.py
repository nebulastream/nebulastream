# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-cased-distilled-squad level=verbatim stage=pre
# Source: model card (https://huggingface.co/distilbert/distilbert-base-cased-distilled-squad), "How to Get Started":
#   question_answerer = pipeline("question-answering", model='distilbert-base-cased-distilled-squad')
# and the tokenizer call of the question-answering pipeline's preprocess (transformers 4.57.6,
# pipelines/question_answering.py; transformers 5 has no question-answering pipeline): question first, the context
# truncated ("only_second") to max_seq_len = min(model_max_length, 384), doc_stride 128.
# Wrapper: the model is a stock export (input_ids and attention_mask, int64, dynamic sequence length), one VARSIZED field
# per tensor: pre gives the input_ids of the first window of the context as int64 bytes, without padding (the pipeline
# runs one model call per window of 384 tokens), and mask() gives the attention_mask.
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("distilbert/distilbert-base-cased-distilled-squad")

max_seq_len = min(tokenizer.model_max_length, 384)
doc_stride = min(max_seq_len // 2, 128)


def pre(question, context):
    encoded_inputs = tokenizer(
        text=question,
        text_pair=context,
        padding="do_not_pad",
        truncation="only_second",
        max_length=max_seq_len,
        stride=doc_stride,
        return_token_type_ids=True,
        return_overflowing_tokens=True,
        return_offsets_mapping=True,
        return_special_tokens_mask=True,
    )
    return np.array(encoded_inputs["input_ids"][0], dtype=np.int64).tobytes()  # Wrapper: the first window as int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of the tokenizer call; without padding, one 1 per id
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()
