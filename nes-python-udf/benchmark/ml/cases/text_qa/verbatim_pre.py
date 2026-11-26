# codon-fuzz: entry=pre args=VARSIZED,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# codon-fuzz-compare: f32 rtol=0 atol=0
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=distilbert/distilbert-base-cased-distilled-squad level=verbatim stage=pre
# Source: model card (https://huggingface.co/distilbert/distilbert-base-cased-distilled-squad), "How to Get Started":
#   question_answerer = pipeline("question-answering", model='distilbert-base-cased-distilled-squad')
# and the tokenizer call of the question-answering pipeline's preprocess (transformers 4.57.6,
# pipelines/question_answering.py; transformers 5 has no question-answering pipeline): question first, the context
# truncated ("only_second") to max_seq_len = min(model_max_length, 384), doc_stride 128.
# Wrapper: NES gives the model one float32 tensor of fixed size, so the tokens are padded to 384 and only the first window
# of the context is used (the pipeline runs one model call per window of 384 tokens). input_ids and attention_mask are
# concatenated as float32 bytes (the exported model casts them back).
import numpy as np
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("distilbert/distilbert-base-cased-distilled-squad")

max_seq_len = min(tokenizer.model_max_length, 384)
doc_stride = min(max_seq_len // 2, 128)


def pre(question, context):
    encoded_inputs = tokenizer(
        text=question,
        text_pair=context,
        padding="max_length",  # Wrapper: the pipeline does not pad
        truncation="only_second",
        max_length=max_seq_len,
        stride=doc_stride,
        return_token_type_ids=True,
        return_overflowing_tokens=True,
        return_offsets_mapping=True,
        return_special_tokens_mask=True,
    )
    # Wrapper: the first window as one float32 tensor
    return np.array(encoded_inputs["input_ids"][0] + encoded_inputs["attention_mask"][0], dtype=np.float32).tobytes()
