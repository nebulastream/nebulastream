# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the audio_wav2vec2 case: model, ONNX export, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
     (inputs/pre.jsonl is committed; to make it again, pyarrow reads the dataset's parquet file:
      source ../../env.sh && ${ML_PYTHON% python} --with pyarrow python prepare.py --inputs)
- Exports Wav2Vec2ForCTC as a stock export (as optimum or the transformers ONNX guide do it, no wrapper for NES): input
  input_values float32 [batch, sequence] (the samples, normalized by the feature extractor, not padded), output logits
  float32 [batch, frames, 32] (CTC logits). NES sets the sequence length per tuple from the size of the field.
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: the transformers automatic-speech-recognition pipeline result per input, and pre + ONNX + verbatim
  post (both on the clip without padding).
- Prints the max abs difference between the port and the verbatim level (pre; post: equal texts), in CPython, and the
  onnxruntime time per call with one thread for a 5 s and the long clip.
"""

import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "facebook/wav2vec2-base-960h"
RATE = 16000
SPEECH_IDS = ["1272-141231-0013", "1272-135031-0009", "1272-135031-0018", "1272-141231-0024", "1272-141231-0020"]
LONG_ID = "1272-141231-0010"  # 10.76 s: longer than the 5 s of the former fixed input length


def make_inputs():
    """inputs/pre.jsonl: rows [sample_rate, "<base64 of float32 little-endian samples>"]: 5 LibriSpeech clips (<= 5 s) of
    hf-internal-testing/librispeech_asr_dummy, synthetic clips (as in audio_ast) and, as the last row, a LibriSpeech clip of
    10.76 s. Needs pyarrow (see the docstring)."""
    import io

    import pyarrow.parquet as pq
    import soundfile
    from huggingface_hub import hf_hub_download

    path = hf_hub_download("hf-internal-testing/librispeech_asr_dummy", "clean/validation-00000-of-00001.parquet",
                           repo_type="dataset", revision="5be91486e11a2d616f4ec5db8d3fd248585ac07a")
    clips = {}
    for row in pq.read_table(path).to_pylist():
        if row["id"] in SPEECH_IDS + [LONG_ID]:
            audio, rate = soundfile.read(io.BytesIO(row["audio"]["bytes"]), dtype="float32")
            assert rate == RATE
            clips[row["id"]] = audio
    t = np.arange(2 * RATE) / RATE
    rows = [[RATE, clips[name]] for name in SPEECH_IDS]
    rows += [[RATE, np.zeros(RATE, np.float32)],                                            # 1 s silence
             [RATE, (0.5 * np.sin(2 * np.pi * 440.0 * t)).astype(np.float32)],               # 2 s 440 Hz sine
             [RATE, (0.1 * np.random.default_rng(0).standard_normal(RATE)).astype(np.float32)],  # 1 s white noise
             [RATE, clips[SPEECH_IDS[0]][:RATE // 10]],                                      # 0.1 s
             [8000, clips[SPEECH_IDS[1]][::2]],                                              # wrong sample rate: error
             [RATE, clips[LONG_ID]]]                                                         # 10.76 s
    mlprep.write_rows(os.path.join(CASE, "inputs/pre.jsonl"),
                      [[rate, base64.b64encode(np.asarray(audio, "<f4").tobytes()).decode("ascii")] for rate, audio in rows])


def samples(data):
    return np.frombuffer(base64.b64decode(data), dtype="<f4")


def run_onnx(session, tensor):
    """The stock export: input_values [1, samples] in, logits [1, frames, 32] out (as NES calls it, batch 1)."""
    x = np.frombuffer(tensor, dtype=np.float32).reshape(1, -1)
    (logits,) = session.run(["logits"], {"input_values": x})
    return np.ascontiguousarray(logits, dtype=np.float32).tobytes()


def onnx_time_per_call(path, tensor, rounds=3):
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    run_onnx(session, tensor)
    start = time.perf_counter()
    for _ in range(rounds):
        run_onnx(session, tensor)
    return (time.perf_counter() - start) / rounds


def main():
    if "--inputs" in sys.argv:
        make_inputs()
    import torch
    from transformers import Wav2Vec2ForCTC, Wav2Vec2Processor, pipeline

    def load():
        return Wav2Vec2ForCTC.from_pretrained(MODEL, attn_implementation="eager").eval()

    processor = Wav2Vec2Processor.from_pretrained(MODEL)
    vocab = sorted(processor.tokenizer.get_vocab().items(), key=lambda item: item[1])
    port_post = mlprep.load_case_module(CASE, "port_post")
    assert [token for token, _ in vocab] == port_post.VOCAB, "port_post.VOCAB differs from vocab.json"

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    rows = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))

    onnx_path = os.path.join(mlprep.model_dir("audio_wav2vec2"), "model.onnx")
    # A real input (the first speech clip): tracing records the control flow of this example. The stock export: the
    # model's own input and output names, dynamic batch and sequence (the transformers ONNX guide, optimum).
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre(*rows[0]), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(load(), (example,), onnx_path, input_names=["input_values"], output_names=["logits"],
                      dynamic_axes={"input_values": {0: "batch", 1: "sequence"}, "logits": {0: "batch", 1: "frames"}},
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = load()
    transcribe = pipeline("automatic-speech-recognition", model=MODEL)

    post_rows, expected, pre_diff, post_mismatches, shapes = [], [], 0.0, 0, []
    for rate, data in rows:
        try:
            tensor = verbatim_pre.pre(rate, data)
        except ValueError as error:
            print(f"rate {rate}: verbatim pre raises ValueError ({str(error)[:60]}...)")
            continue
        logits = run_onnx(session, tensor)
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1)).logits
        shapes.append(f"{len(samples(data))}->{tuple(reference.shape)}")
        onnx_vs_torch = float(np.abs(np.frombuffer(logits, dtype=np.float32) - reference.numpy().ravel()).max())
        # float32 round-off of the deep CNN + transformer: up to ~0.03 on logits of magnitude ~30; the argmax must agree.
        assert onnx_vs_torch < 0.1, onnx_vs_torch
        assert len(np.frombuffer(tensor, dtype=np.float32)) == len(samples(data))  # not padded
        assert (np.frombuffer(logits, dtype=np.float32).reshape(-1, 32).argmax(-1) == reference.numpy()[0].argmax(-1)).all()
        post_rows.append([mlprep.b64(logits)])
        result = verbatim_post.post(logits)
        piped = transcribe({"raw": samples(data).copy(), "sampling_rate": rate})["text"]
        expected.append({"input": f"{rate} Hz, {len(samples(data))} samples", "pipeline": piped, "pre_onnx_post": result,
                         "agrees": result == piped, "onnx_vs_torch": onnx_vs_torch})
        pre_diff = max(pre_diff, float(np.abs(np.frombuffer(port_pre.pre(rate, data), np.float32)
                                              - np.frombuffer(tensor, np.float32)).max()))
        if port_post.post(logits) != result:
            post_mismatches += 1
            print("port post differs:", repr(port_post.post(logits)), repr(result))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print("input samples -> output shape:", ", ".join(shapes))
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"max |onnx - torch| {max(e['onnx_vs_torch'] for e in expected):.2e}, "
          f"port vs verbatim: pre max abs diff {pre_diff:.3e}, post differs on {post_mismatches}")
    five_seconds = verbatim_pre.pre(RATE, base64.b64encode(np.zeros(5 * RATE, "<f4").tobytes()).decode("ascii"))
    print(f"onnxruntime, 1 thread: {onnx_time_per_call(onnx_path, five_seconds) * 1000:.0f} ms per call for 5 s, "
          f"{onnx_time_per_call(onnx_path, verbatim_pre.pre(*rows[-1])) * 1000:.0f} ms for the last row "
          f"({len(samples(rows[-1][1])) / RATE:.2f} s); model.onnx {os.path.getsize(onnx_path) / 1e6:.0f} MB")


if __name__ == "__main__":
    main()
