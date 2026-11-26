# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# ml-case: model=openai/whisper-tiny level=verbatim stage=post
# Source: model card (https://huggingface.co/openai/whisper-tiny), "English to English":
#   transcription = processor.batch_decode(predicted_ids, skip_special_tokens=True)
# Wrapper: the token ids [1, 64] of the whisper_loop model arrive as float32 bytes; the result is the transcription.
import torch
from transformers import WhisperProcessor

processor = WhisperProcessor.from_pretrained("openai/whisper-tiny")


def post(data):
    predicted_ids = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1).long()  # Wrapper
    transcription = processor.batch_decode(predicted_ids, skip_special_tokens=True)
    return transcription[0]  # Wrapper
