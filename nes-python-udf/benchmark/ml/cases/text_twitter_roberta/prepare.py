# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_twitter_roberta case: model, ONNX export, vocabulary and merges modules, post inputs and end-to-end
expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as a stock export (as optimum or the transformers ONNX guide export it, no wrapper for NES): the inputs
  input_ids and attention_mask (int64 [batch, sequence], both dynamic) and the output logits (float32 [batch, 3]). NES runs
  it with one VARSIZED field per tensor; the token ids are not padded and are truncated to the model's 512 positions.
- generated/vocab_twitter_roberta.py (vocab.json, token i is line i) and generated/merges_twitter_roberta.py (merges.txt
  without the version line, merge i is line i).
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the sentiment-analysis pipeline (top_k=None, tokenizer limited to 512 tokens) on the
  preprocess()ed text, and whether pre + ONNX + verbatim post gives it.
- Prints where the port differs from the verbatim level (in CPython).
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from huggingface_hub import hf_hub_download  # noqa: E402
from transformers import AutoModelForSequenceClassification, AutoTokenizer, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "cardiffnlp/twitter-roberta-base-sentiment-latest"
MAX_LENGTH = 512
INPUTS = ["input_ids", "attention_mask"]
OUTPUTS = ["logits"]


def int64_tensor(data):
    return torch.from_numpy(np.frombuffer(data, dtype=np.int64).copy()).reshape(1, -1)


def single_thread_ms(path, feed, runs=10):
    import onnxruntime
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    session.run(None, feed)
    start = time.perf_counter()
    for _ in range(runs):
        session.run(None, feed)
    return (time.perf_counter() - start) / runs * 1e3


def same_ranking(a, b, rtol=1e-5, atol=1e-6):
    return [x["label"] for x in a] == [y["label"] for y in b] and \
        all(abs(x["score"] - y["score"]) <= atol + rtol * abs(y["score"]) for x, y in zip(a, b))


def main():
    with open(hf_hub_download(MODEL, "vocab.json"), encoding="utf-8") as file:
        vocab = sorted(json.load(file).items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    assert dict(vocab) == AutoTokenizer.from_pretrained(MODEL).get_vocab()
    mlprep.write_vocab_module("vocab_twitter_roberta", [token for token, _ in vocab])
    with open(hf_hub_download(MODEL, "merges.txt"), encoding="utf-8") as file:
        lines = file.read().split("\n")
    assert lines[0].startswith("#version") and lines[-1] == ""
    mlprep.write_vocab_module("merges_twitter_roberta", lines[1:-1])  # as get_encoder() of encoder.py: [1:-1]

    model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
    onnx_path = os.path.join(mlprep.model_dir("text_twitter_roberta"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    # A real input: tracing records the control flow of this example.
    example_ids = verbatim_pre.pre("a b c")
    example = (int64_tensor(example_ids), int64_tensor(verbatim_pre.mask(example_ids)))
    torch.onnx.export(model, example, onnx_path, input_names=INPUTS, output_names=OUTPUTS,
                      dynamic_axes={"input_ids": {0: "batch", 1: "sequence"}, "attention_mask": {0: "batch", 1: "sequence"},
                                    "logits": {0: "batch"}},
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    assert [i.name for i in session.get_inputs()] == INPUTS and [o.name for o in session.get_outputs()] == OUTPUTS
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    # The tokenizer of the model has no model_max_length; the UDFs truncate at the model's 512 positions.
    sentiment_task = pipeline("sentiment-analysis", model=MODEL,
                              tokenizer=AutoTokenizer.from_pretrained(MODEL, model_max_length=MAX_LENGTH), top_k=None)

    post_rows, expected, pre_mismatches, post_mismatches, onnx_diff, lengths = [], [], 0, 0, 0.0, []
    for (text,) in mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl")):
        ids = verbatim_pre.pre(text)
        attention_mask = verbatim_pre.mask(ids)
        lengths.append(len(ids) // 8)
        feed = {"input_ids": int64_tensor(ids).numpy(), "attention_mask": int64_tensor(attention_mask).numpy()}
        (onnx_logits,) = session.run(None, feed)
        logits = np.ascontiguousarray(onnx_logits, dtype=np.float32).tobytes()
        with torch.no_grad():
            reference = reference_model(input_ids=int64_tensor(ids), attention_mask=int64_tensor(attention_mask)).logits
        onnx_diff = max(onnx_diff, float(np.abs(onnx_logits.ravel() - reference.numpy().ravel()).max()))
        assert np.allclose(onnx_logits.ravel(), reference.numpy().ravel(), atol=1e-4), text
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        ranking = sentiment_task(verbatim_pre.preprocess(text), truncation=True)
        ranking = ranking[0] if isinstance(ranking[0], list) else ranking
        piped = [{"label": x["label"], "score": float(x["score"])} for x in ranking]
        agrees = same_ranking(result, piped, rtol=1e-4, atol=1e-5)
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        if not agrees:
            print("pipeline differs:", repr(text), piped, result)
        if port_pre.pre(text) != ids or port_pre.mask(ids) != attention_mask:
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        if not same_ranking(json.loads(port_post.post(logits)), result):
            post_mismatches += 1
            print("port post differs:", repr(text))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch: max abs diff of the logits {onnx_diff:.3g}; sequence lengths {lengths}")
    first = mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl"))[0][0]
    ids = verbatim_pre.pre(first)
    feed = {"input_ids": int64_tensor(ids).numpy(), "attention_mask": int64_tensor(verbatim_pre.mask(ids)).numpy()}
    print(f"onnxruntime, 1 thread: {single_thread_ms(onnx_path, feed):.1f} ms per call ({len(ids) // 8} tokens), "
          f"model.onnx {os.path.getsize(onnx_path) / 1e6:.1f} MB")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
