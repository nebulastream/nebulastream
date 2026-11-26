# codon-fuzz: entry=glue args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/glue.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/wav2vec2-base-960h+distilbert/distilbert-base-uncased-finetuned-sst-2-english level=verbatim stage=glue
# Chain stage 2 of 3 (between model A and model B): the CTC logits of wav2vec2 to the transcript, then the transcript to
# the input of the DistilBERT SST-2 classifier.
# Source: model card of facebook/wav2vec2-base-960h (https://huggingface.co/facebook/wav2vec2-base-960h), "Usage":
#   predicted_ids = torch.argmax(logits, dim=-1)
#   transcription = processor.batch_decode(predicted_ids)
# and model card of distilbert/distilbert-base-uncased-finetuned-sst-2-english, "How to Get Started":
#   tokenizer = DistilBertTokenizer.from_pretrained(...); inputs = tokenizer("Hello, my dog is cute", return_tensors="pt")
# The transcript is upper case; the uncased tokenizer (do_lower_case=True) makes it lower case.
# Wrapper: transcribe() and tokenize() are separate UDFs, so that the query keeps the transcript as a field for the post
# UDF; glue() is both in one call (the codon_diff entry). The logits [1, frames, 32] arrive as float32 bytes. Model B (a
# stock export) has two int64 inputs with a dynamic sequence length: tokenize() gives input_ids as int64 bytes (not
# padded, truncated to the model's 512 positions), mask() gives the attention_mask for these ids.
import numpy as np
import torch
from transformers import DistilBertTokenizer, Wav2Vec2Processor

processor = Wav2Vec2Processor.from_pretrained("facebook/wav2vec2-base-960h")
tokenizer = DistilBertTokenizer.from_pretrained("distilbert/distilbert-base-uncased-finetuned-sst-2-english")


def transcribe(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1, 32)  # Wrapper
    predicted_ids = torch.argmax(logits, dim=-1)
    transcription = processor.batch_decode(predicted_ids)
    return transcription[0]  # Wrapper


def tokenize(text):
    inputs = tokenizer(text, return_tensors="np", truncation=True)
    return inputs["input_ids"][0].astype(np.int64).tobytes()  # Wrapper: int64 bytes


def mask(input_ids):  # Wrapper: the attention_mask of one sequence without padding is one 1 per token
    return np.ones(len(input_ids) // 8, dtype=np.int64).tobytes()


def glue(data):  # Wrapper
    return tokenize(transcribe(data))  # Wrapper
