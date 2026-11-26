# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_toxicity case: model, ONNX export, vocabulary module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 256] (input_ids and attention_mask, padded to
  128) and one float32 output [1, 6] (logits). The wrapper casts the input to int64.
- inputs/post.jsonl: the logits of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, pipeline("text-classification", top_k=None, function_to_apply="sigmoid") and
  pre + ONNX + verbatim post.
- Prints where the port differs from the verbatim level (in CPython) and the onnxruntime time of one call on one thread.
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import onnxruntime  # noqa: E402
import torch  # noqa: E402
from transformers import AutoModelForSequenceClassification, AutoTokenizer, pipeline  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "unitary/toxic-bert"
MAX_LENGTH = 128


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_LENGTH].to(torch.int64)
        mask = x[:, MAX_LENGTH:].to(torch.int64)
        return self.model(input_ids=ids, attention_mask=mask).logits


def single_thread_seconds(path, tensor, shape, runs=20):
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    mlprep.run_onnx(session, tensor, shape)
    start = time.perf_counter()
    for _ in range(runs):
        mlprep.run_onnx(session, tensor, shape)
    return (time.perf_counter() - start) / runs


def same_scores(a, b, rtol=1e-5, atol=1e-6):
    return [x["label"] for x in a] == [y["label"] for y in b] and all(
        abs(x["score"] - y["score"]) <= atol + rtol * abs(y["score"]) for x, y in zip(a, b))


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
    assert tokenizer.do_lower_case
    vocab = sorted(tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    # The same vocabulary as bert-base-uncased (text_sst2, text_fillmask write the same module).
    assert tokenizer.get_vocab() == AutoTokenizer.from_pretrained("google-bert/bert-base-uncased").get_vocab()
    mlprep.write_vocab_module("vocab_bert_base_uncased", [token for token, _ in vocab])

    model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
    assert model.config.problem_type == "multi_label_classification"
    onnx_path = os.path.join(mlprep.model_dir("text_toxicity"), "model.onnx")
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    # A real input: tracing records the control flow of this example (an all-zero mask takes other paths).
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre("a b c"), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["logits"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval())

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    classifier = pipeline("text-classification", model=MODEL, top_k=None)

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff = [], [], 0, 0, 0.0
    for (text,) in mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl")):
        tensor = verbatim_pre.pre(text)
        logits = mlprep.run_onnx(session, tensor, (1, 2 * MAX_LENGTH))
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        onnx_logits = np.frombuffer(logits, dtype=np.float32)
        max_onnx_diff = max(max_onnx_diff, float(np.abs(onnx_logits - reference.numpy().ravel()).max()))
        assert np.allclose(onnx_logits, reference.numpy().ravel(), atol=1e-4), text
        post_rows.append([mlprep.b64(logits)])
        result = json.loads(verbatim_post.post(logits))
        piped = classifier(text, function_to_apply="sigmoid")
        if piped and isinstance(piped[0], list):  # one text gives a list with one result
            piped = piped[0]
        agrees = same_scores(result, piped, rtol=1e-4, atol=1e-5)
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "agrees": agrees})
        if not agrees:
            print("pipeline differs:", repr(text), piped, result)
        if port_pre.pre(text) != tensor:
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        ported = json.loads(port_post.post(logits))
        if not same_scores(ported, result):
            post_mismatches += 1
            print("port post differs:", repr(text), ported, result)
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}")
    print(f"ONNX size {os.path.getsize(onnx_path) / 1e6:.1f} MB, onnxruntime 1 thread "
          f"{single_thread_seconds(onnx_path, tensor, (1, 2 * MAX_LENGTH)) * 1000:.1f} ms per call")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)}, "
          f"port pre differs on {pre_mismatches}, port post differs on {post_mismatches}")
    for e in expected:
        print(f"  {e['pre_onnx_post'][0]['label']:>13} {e['pre_onnx_post'][0]['score']:.3f}  {e['input']}")


if __name__ == "__main__":
    main()
