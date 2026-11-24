# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the audio_ast case: model, ONNX export, label module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
     (inputs/pre.jsonl is committed; to make it again, pyarrow reads the dataset's parquet file:
      source ../../env.sh && ${ML_PYTHON% python} --with pyarrow python prepare.py --inputs)
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 1024, 128] (the normalized log-mel
  filter bank of ASTFeatureExtractor, padded or cut to 1024 frames) and one float32 output [1, 527] (logits).
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: the transformers audio-classification pipeline result per input (function_to_apply="sigmoid",
  top_k=5), and whether pre + ONNX + verbatim post gives it.
- Prints the max abs difference between the port and the verbatim level (pre and post, in CPython).
"""

import base64
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "MIT/ast-finetuned-audioset-10-10-0.4593"
SHAPE = (1, 1024, 128)
RATE = 16000
SPEECH_IDS = ["1272-141231-0013", "1272-135031-0009", "1272-135031-0018", "1272-141231-0024", "1272-141231-0020"]


def make_inputs():
    """inputs/pre.jsonl: rows [sample_rate, "<base64 of float32 little-endian samples>"]: 5 LibriSpeech clips (<= 5 s) of
    hf-internal-testing/librispeech_asr_dummy and synthetic clips. Needs pyarrow (see the module docstring)."""
    import io

    import pyarrow.parquet as pq
    import soundfile
    from huggingface_hub import hf_hub_download

    path = hf_hub_download("hf-internal-testing/librispeech_asr_dummy", "clean/validation-00000-of-00001.parquet",
                           repo_type="dataset", revision="5be91486e11a2d616f4ec5db8d3fd248585ac07a")
    clips = {}
    for row in pq.read_table(path).to_pylist():
        if row["id"] in SPEECH_IDS:
            audio, rate = soundfile.read(io.BytesIO(row["audio"]["bytes"]), dtype="float32")
            assert rate == RATE and len(audio) <= 5 * RATE
            clips[row["id"]] = audio
    t = np.arange(2 * RATE) / RATE
    rows = [[RATE, clips[name]] for name in SPEECH_IDS]
    rows += [[RATE, np.zeros(RATE, np.float32)],                                            # 1 s silence
             [RATE, (0.5 * np.sin(2 * np.pi * 440.0 * t)).astype(np.float32)],               # 2 s 440 Hz sine
             [RATE, (0.1 * np.random.default_rng(0).standard_normal(RATE)).astype(np.float32)],  # 1 s white noise
             [RATE, clips[SPEECH_IDS[0]][:RATE // 10]],                                      # 0.1 s
             [8000, clips[SPEECH_IDS[1]][::2]]]                                              # wrong sample rate: error
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"),
                      [[rate, base64.b64encode(np.asarray(audio, "<f4").tobytes()).decode("ascii")] for rate, audio in rows])


def samples(data):
    return np.frombuffer(base64.b64decode(data), dtype="<f4")


def main():
    if "--inputs" in sys.argv:
        make_inputs()
    import torch
    from transformers import ASTForAudioClassification, pipeline
    from transformers.utils import is_speech_available

    # Without torchaudio, ASTFeatureExtractor computes the filter bank with the numpy audio_utils (deterministic: no
    # dither). The verbatim and port levels both follow that path.
    assert not is_speech_available(), "torchaudio is installed: ASTFeatureExtractor would use torchaudio's kaldi.fbank"

    class SingleTensor(torch.nn.Module):
        def __init__(self, model):
            super().__init__()
            self.model = model

        def forward(self, x):
            return self.model(input_values=x).logits

    def load():
        return ASTForAudioClassification.from_pretrained(MODEL, attn_implementation="eager").eval()

    model = load()
    labels = [model.config.id2label[i] for i in range(model.config.num_labels)]
    mlprep.write_vocab_module("labels_audioset", labels)

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))

    onnx_path = os.path.join(mlprep.model_dir("audio_ast"), "model.onnx")
    # A real input (the first speech clip): tracing records the control flow of this example.
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*rows[0]), dtype=np.float32).copy()).reshape(SHAPE)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(load())
    classify = pipeline("audio-classification", model=MODEL)

    post_rows, expected, pre_diff, post_diff = [], [], 0.0, 0.0
    for rate, data in rows:
        try:
            tensor = verbatim_pre.pre(rate, data)
        except ValueError as error:
            print(f"rate {rate}: verbatim pre raises ValueError ({str(error)[:60]}...)")
            continue
        logits = mlprep.run_onnx(session, tensor, SHAPE)
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(SHAPE))
        onnx_vs_torch = float(np.abs(np.frombuffer(logits, dtype=np.float32) - reference.numpy().ravel()).max())
        assert onnx_vs_torch < 1e-3, onnx_vs_torch
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        piped = classify(samples(data).copy(), top_k=5, function_to_apply="sigmoid")
        agrees = [r["label"] for r in result] == [p["label"] for p in piped] and \
            all(abs(r["score"] - p["score"]) < 1e-4 for r, p in zip(result, piped))
        expected.append({"input": f"{rate} Hz, {len(samples(data))} samples", "pipeline": piped, "pre_onnx_post": result,
                         "agrees": agrees, "onnx_vs_torch": onnx_vs_torch})
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_pre.pre(rate, data), np.float32)
                                              - np.frombuffer(tensor, np.float32)).max()))
        port_result = json.loads(port_post.post(logits))
        assert [r["label"] for r in port_result] == [r["label"] for r in result]
        post_diff = max(post_diff, max(abs(a["score"] - b["score"]) for a, b in zip(port_result, result)))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"max |onnx - torch| {max(e['onnx_vs_torch'] for e in expected):.2e}, "
          f"port vs verbatim max abs diff: pre {pre_diff:.3e}, post {post_diff:.3e}")


if __name__ == "__main__":
    main()
