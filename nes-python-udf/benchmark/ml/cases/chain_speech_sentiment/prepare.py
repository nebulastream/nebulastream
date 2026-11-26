# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the chain_speech_sentiment case: speech recognition, then sentiment of the transcript.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Model A: facebook/wav2vec2-base-960h as in cases/audio_wav2vec2: float32 [1, 80000] -> float32 [1, 249, 32] (CTC
  logits), exported to $ML_MODELS/chain_speech_sentiment/model_a.onnx.
- Model B: distilbert-base-uncased-finetuned-sst-2-english as in cases/text_sst2: float32 [1, 256] (input_ids and
  attention_mask, padded to 128) -> float32 [1, 2] (logits), exported to model_b.onnx.
- inputs/pre.jsonl: the 16 kHz rows of cases/audio_wav2vec2/inputs/pre.jsonl (the 8 kHz row only tests the error).
- inputs/glue.jsonl: the model A logits (onnxruntime) on the verbatim pre of each input.
- inputs/post.jsonl: [model B logits (onnxruntime) on the verbatim glue, transcript].
- expected/e2e.jsonl: the pipelines (automatic-speech-recognition on the clip without padding, then sentiment-analysis
  on its text) against pre + ONNX A + verbatim glue + ONNX B + verbatim post.
- $ML_MODELS/chain_speech_sentiment/data/chain_speech_sentiment/clips.csv: the rows of query.test, and the expected
  query results (the port chain in CPython, score rounded to 4 digits) are printed.
- Prints the max differences between the port and the verbatim level per stage, in CPython.
"""

import base64
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from transformers import (AutoModelForSequenceClassification, AutoTokenizer, Wav2Vec2ForCTC,  # noqa: E402
                          pipeline)

CASE = os.path.dirname(os.path.abspath(__file__))
NAME = "chain_speech_sentiment"
ASR_MODEL = "facebook/wav2vec2-base-960h"
SST2_MODEL = "distilbert/distilbert-base-uncased-finetuned-sst-2-english"
RATE = 16000
SHAPE_A = (1, 5 * RATE)
MAX_LENGTH = 128
SHAPE_B = (1, 2 * MAX_LENGTH)
QUERY_ROWS = 6  # the 5 speech clips and the silence clip


class AsrTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        return self.model(x).logits


class Sst2Tensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_LENGTH].to(torch.int64)
        mask = x[:, MAX_LENGTH:].to(torch.int64)
        return self.model(input_ids=ids, attention_mask=mask).logits


def load_asr():
    return AsrTensor(Wav2Vec2ForCTC.from_pretrained(ASR_MODEL, attn_implementation="eager").eval())


def load_sst2():
    return Sst2Tensor(AutoModelForSequenceClassification.from_pretrained(SST2_MODEL, attn_implementation="eager").eval())


def export(model, example, path, output_name):
    torch.onnx.export(model, (example,), path, input_names=["x"], output_names=[output_name], opset_version=17,
                      dynamo=False)
    return mlprep.onnx_session(path)


def as_tensor(data, shape):
    return torch.from_numpy(np.frombuffer(data, dtype=np.float32).copy()).reshape(shape)


def main():
    stages = {name: mlprep.load_case_module(CASE, name) for name in
              ("verbatim_pre", "verbatim_glue", "verbatim_post", "port_pre", "port_glue", "port_post")}

    # The vocabulary module of cases/text_sst2 (the same tokenizer); written here too, so this case is self-contained.
    tokenizer = AutoTokenizer.from_pretrained(SST2_MODEL)
    vocab = sorted(tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    tokens = [token for token, _ in vocab]
    vocab_path = os.path.join(mlprep.ML, "generated", "vocab_bert_base_uncased.py")
    if not os.path.exists(vocab_path):
        mlprep.write_vocab_module("vocab_bert_base_uncased", tokens)
    assert stages["port_glue"].TOKENS == tokens, "generated/vocab_bert_base_uncased.py differs from the tokenizer"
    asr_vocab = sorted(stages["verbatim_glue"].processor.tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [token for token, _ in asr_vocab] == stages["port_glue"].CTC_VOCAB, "port_glue.CTC_VOCAB differs from vocab.json"

    rows = [row for row in mlprep.read_rows(os.path.join(CASE, "../audio_wav2vec2/inputs/pre.jsonl")) if row[0] == RATE]
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"), rows)

    models = mlprep.model_dir(NAME)
    # Real inputs as tracing examples: tracing records the control flow of the example.
    example_a = as_tensor(stages["verbatim_pre"].pre(*rows[0]), SHAPE_A)
    session_a = export(load_asr(), example_a, os.path.join(models, "model_a.onnx"), "logits")
    example_b = as_tensor(stages["verbatim_glue"].tokenize("a b c"), SHAPE_B)
    session_b = export(load_sst2(), example_b, os.path.join(models, "model_b.onnx"), "logits")
    # The export changes the state of the traced model, so the torch references are fresh instances.
    reference_a, reference_b = load_asr(), load_sst2()
    transcribe = pipeline("automatic-speech-recognition", model=ASR_MODEL)
    classify = pipeline("sentiment-analysis", model=SST2_MODEL)

    glue_rows, post_rows, expected, query = [], [], [], []
    diff = {"onnx_a": 0.0, "onnx_b": 0.0, "pre": 0.0, "score": 0.0}
    mismatches = {"transcript": 0, "glue": 0, "label": 0}
    for rate, data in rows:
        # Verbatim chain.
        tensor_a = stages["verbatim_pre"].pre(rate, data)
        logits_a = mlprep.run_onnx(session_a, tensor_a, SHAPE_A)
        with torch.no_grad():
            torch_a = reference_a(as_tensor(tensor_a, SHAPE_A)).numpy()
        onnx_a = np.frombuffer(logits_a, dtype=np.float32)
        diff["onnx_a"] = max(diff["onnx_a"], float(np.abs(onnx_a - torch_a.ravel()).max()))
        assert (onnx_a.reshape(-1, 32).argmax(-1) == torch_a[0].argmax(-1)).all()
        glue_rows.append([mlprep.b64(logits_a)])
        transcript = stages["verbatim_glue"].transcribe(logits_a)
        tensor_b = stages["verbatim_glue"].glue(logits_a)
        assert tensor_b == stages["verbatim_glue"].tokenize(transcript)
        logits_b = mlprep.run_onnx(session_b, tensor_b, SHAPE_B)
        with torch.no_grad():
            torch_b = reference_b(as_tensor(tensor_b, SHAPE_B)).numpy()
        diff["onnx_b"] = max(diff["onnx_b"], float(np.abs(np.frombuffer(logits_b, np.float32) - torch_b.ravel()).max()))
        post_rows.append([mlprep.b64(logits_b), transcript])
        result = json.loads(stages["verbatim_post"].post(logits_b, transcript))

        # The official pipelines, on the clip without padding.
        audio = np.frombuffer(base64.b64decode(data), dtype="<f4").copy()
        piped_text = transcribe({"raw": audio, "sampling_rate": rate})["text"]
        piped = classify(piped_text, truncation=True, max_length=MAX_LENGTH)[0]
        agrees = (piped_text == result["transcript"] and piped["label"] == result["label"]
                  and abs(piped["score"] - result["score"]) < 1e-4)
        expected.append({"input": f"{rate} Hz, {len(audio)} samples",
                         "pipeline": {"label": piped["label"], "score": piped["score"], "transcript": piped_text},
                         "pre_onnx_glue_onnx_post": result, "agrees": agrees})

        # Port chain, stage by stage against the verbatim one.
        port_tensor_a = stages["port_pre"].pre(rate, data)
        diff["pre"] = max(diff["pre"], float(np.abs(np.frombuffer(port_tensor_a, np.float32)
                                                    - np.frombuffer(tensor_a, np.float32)).max()))
        if stages["port_glue"].transcribe(logits_a) != transcript:
            mismatches["transcript"] += 1
            print("port transcribe differs:", repr(stages["port_glue"].transcribe(logits_a)), repr(transcript))
        if stages["port_glue"].glue(logits_a) != tensor_b:
            mismatches["glue"] += 1
            print("port glue differs:", repr(transcript))
        port_result = json.loads(stages["port_post"].post(logits_b, transcript))
        mismatches["label"] += port_result["label"] != result["label"] or port_result["transcript"] != transcript
        diff["score"] = max(diff["score"], abs(port_result["score"] - result["score"]))

        # The whole port chain (as query.test runs it, with onnxruntime in place of OpenVINO).
        if len(query) < QUERY_ROWS:
            port_logits_a = mlprep.run_onnx(session_a, port_tensor_a, SHAPE_A)
            port_transcript = stages["port_glue"].transcribe(port_logits_a)
            port_logits_b = mlprep.run_onnx(session_b, stages["port_glue"].tokenize(port_transcript), SHAPE_B)
            chained = json.loads(stages["port_post"].post(port_logits_b, port_transcript))
            chained["score"] = round(chained["score"], 4)
            query.append((rate, data, chained))

    mlprep.write_rows(os.path.join(CASE, "inputs/glue.jsonl"), glue_rows)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)

    data_dir = os.path.join(models, "data", NAME)
    os.makedirs(data_dir, exist_ok=True)
    with open(os.path.join(data_dir, "clips.csv"), "w", encoding="ascii") as file:
        for rate, data, _ in query:
            file.write(f"{rate},{data}\n")
    print(f"query.test data: {data_dir}/clips.csv ({len(query)} rows); expected results:")
    for _, _, chained in query:
        print(json.dumps({"label": chained["label"], "score": chained["score"], "transcript": chained["transcript"]}))

    print(f"{len(expected)} inputs, pipelines agree on {sum(e['agrees'] for e in expected)}, "
          f"max |onnx - torch| A {diff['onnx_a']:.2e} B {diff['onnx_b']:.2e}; port vs verbatim: pre max abs diff "
          f"{diff['pre']:.3e}, transcript differs on {mismatches['transcript']}, glue tensor differs on "
          f"{mismatches['glue']}, post label/transcript differs on {mismatches['label']}, score max abs diff "
          f"{diff['score']:.2e}")


if __name__ == "__main__":
    main()
