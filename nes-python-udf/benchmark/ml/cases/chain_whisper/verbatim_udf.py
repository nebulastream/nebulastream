# codon-fuzz: entry=transcribe args=INT64,VARSIZED returns=VARSIZED
# codon-fuzz-rows: 0
# codon-fuzz-inputs-file: inputs/pre.jsonl
# ml-case: model=openai/whisper-tiny level=verbatim stage=udf
# Variant (b) of the case: ONE UDF from audio to text that runs the published code with the model inside the UDF
# (IN_PROCESS, CPython with torch and transformers), no MODEL_INFERENCE. The decoding loop (one decoder call per token)
# is generate().
# Source: model card (https://huggingface.co/openai/whisper-tiny), "English to English":
#   processor = WhisperProcessor.from_pretrained("openai/whisper-tiny")
#   model = WhisperForConditionalGeneration.from_pretrained("openai/whisper-tiny")
#   forced_decoder_ids = processor.get_decoder_prompt_ids(language="english", task="transcribe")
#   input_features = processor(sample["array"], sampling_rate=sample["sampling_rate"], return_tensors="pt").input_features
#   predicted_ids = model.generate(input_features, forced_decoder_ids=forced_decoder_ids)
#   transcription = processor.batch_decode(predicted_ids, skip_special_tokens=True)
# Wrapper: the input is [sample_rate, base64 of float32 little-endian samples]; the result is the transcription. The
# number of new tokens is bounded by 64 as in variant (a) (max_new_tokens; no test clip reaches it).
import base64

import numpy as np
from transformers import WhisperForConditionalGeneration, WhisperProcessor

processor = WhisperProcessor.from_pretrained("openai/whisper-tiny")
model = WhisperForConditionalGeneration.from_pretrained("openai/whisper-tiny")
forced_decoder_ids = processor.get_decoder_prompt_ids(language="english", task="transcribe")
MAX_NEW_TOKENS = 64  # Wrapper


def transcribe(sample_rate, data):
    array = np.frombuffer(base64.b64decode(data), dtype="<f4")  # Wrapper
    input_features = processor(array, sampling_rate=sample_rate, return_tensors="pt").input_features
    predicted_ids = model.generate(input_features, forced_decoder_ids=forced_decoder_ids, max_new_tokens=MAX_NEW_TOKENS)
    transcription = processor.batch_decode(predicted_ids, skip_special_tokens=True)
    return transcription[0]  # Wrapper
