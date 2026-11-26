# codon-fuzz: entry=post args=BYTES returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/post.jsonl
# codon-fuzz-import-path: nes-python-udf/benchmark/ml/generated
# ml-case: model=facebook/wav2vec2-base-960h level=verbatim stage=post
# Source: model card (https://huggingface.co/facebook/wav2vec2-base-960h), "Usage":
#   predicted_ids = torch.argmax(logits, dim=-1)
#   transcription = processor.batch_decode(predicted_ids)
# Wrapper: the logits [1, frames, 32] (frames depend on the number of samples) arrive as float32 bytes; the result is the
# transcription text.
import torch
from transformers import Wav2Vec2Processor

processor = Wav2Vec2Processor.from_pretrained("facebook/wav2vec2-base-960h")


def post(data):
    logits = torch.frombuffer(bytearray(data), dtype=torch.float32).reshape(1, -1, 32)  # Wrapper
    predicted_ids = torch.argmax(logits, dim=-1)
    transcription = processor.batch_decode(predicted_ids)
    return transcription[0]  # Wrapper
