# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepares the text_minilm case: model, ONNX export, vocabulary module, post inputs and end-to-end expectations.

Run: source ../../env.sh && $ML_PYTHON prepare.py
- Exports the model as a stock export (as optimum's feature-extraction export or the transformers ONNX guide do it, no
  wrapper for NES): the inputs input_ids, attention_mask and token_type_ids (int64, dynamic batch and sequence length)
  and the output last_hidden_state (float32 [batch, sequence, 384]). BertModel also returns pooler_output; the model card
  and sentence-transformers do not use it, and optimum's feature-extraction export leaves it out (as here). model.json gives the fields of MODEL_INFERENCE; the post takes last_hidden_state and the attention_mask
  field, which MODEL_INFERENCE passes through.
- generated/vocab_bert_base_uncased.py: the model's vocabulary; it must be the bert-base-uncased vocabulary of text_sst2.
- inputs/post.jsonl: rows [{"b64": last_hidden_state}, {"b64": attention_mask}], the outputs of the exported model
  (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the sentence-transformers embedding (max_seq_length 512, as the model card's
  truncation=True and the UDFs) and whether pre + ONNX + verbatim post gives it.
- Prints the ONNX vs torch difference, where the port differs from the verbatim level (in CPython) and the onnxruntime
  time of one call on one thread.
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
from sentence_transformers import SentenceTransformer  # noqa: E402
from transformers import AutoModel, AutoTokenizer  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "sentence-transformers/all-MiniLM-L6-v2"
MAX_LENGTH = 512
INPUTS = ["input_ids", "attention_mask", "token_type_ids"]


def model_inputs(pre_module, text):
    """The model inputs as model.json makes them."""
    input_ids = pre_module.pre(text)
    return {"input_ids": input_ids, "attention_mask": pre_module.mask(input_ids),
            "token_type_ids": pre_module.token_types(input_ids)}


def feeds(inputs):
    return {name: np.frombuffer(inputs[name], dtype=np.int64).reshape(1, -1) for name in INPUTS}


class KeywordCall(torch.nn.Module):
    """Calls the model with keyword arguments and returns last_hidden_state, as optimum's export does. Only the call
    convention of the exporter: the ONNX inputs and output are the model's own. torch.onnx.export (TorchScript) with the
    model itself fails: the tracer gives BertModel.forward its parameters up to use_cache as positional values, and a
    transformers decorator of forward passes use_cache once more ("got multiple values for argument 'use_cache'")."""

    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, input_ids, attention_mask, token_type_ids):
        return self.model(input_ids=input_ids, attention_mask=attention_mask,
                          token_type_ids=token_type_ids).last_hidden_state


def single_thread_seconds(path, feed, runs=20):
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = onnxruntime.InferenceSession(path, options, providers=["CPUExecutionProvider"])
    session.run(None, feed)
    start = time.perf_counter()
    for _ in range(runs):
        session.run(None, feed)
    return (time.perf_counter() - start) / runs


def close(a, b, rtol=1e-5, atol=1e-6):
    a, b = np.asarray(a, dtype=np.float64), np.asarray(b, dtype=np.float64)
    return a.shape == b.shape and bool(np.allclose(a, b, rtol=rtol, atol=atol))


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
    assert tokenizer.model_max_length == MAX_LENGTH
    vocab = sorted(tokenizer.get_vocab().items(), key=lambda item: item[1])
    assert [i for _, i in vocab] == list(range(len(vocab)))
    tokens = [token for token, _ in vocab]
    existing = os.path.join(mlprep.ML, "generated", "vocab_bert_base_uncased.py")
    if os.path.exists(existing):
        scope = {}
        with open(existing, encoding="utf-8") as file:
            exec(file.read(), scope)
        assert scope["VOCAB"].split("\n") == tokens, "the MiniLM vocabulary is not the bert-base-uncased one of text_sst2"
        print("vocabulary: same as generated/vocab_bert_base_uncased.py (text_sst2)")
    mlprep.write_vocab_module("vocab_bert_base_uncased", tokens)

    model = AutoModel.from_pretrained(MODEL, attn_implementation="eager").eval()
    onnx_path = os.path.join(mlprep.model_dir("text_minilm"), "model.onnx")
    # A real input: tracing records the control flow of this example (an all-zero mask takes other paths).
    example = tokenizer("This is an example sentence", return_tensors="pt")
    torch.onnx.export(
        KeywordCall(model), tuple(example[name] for name in INPUTS), onnx_path, input_names=INPUTS,
        output_names=["last_hidden_state"],
        dynamic_axes={name: {0: "batch", 1: "sequence"} for name in INPUTS + ["last_hidden_state"]},
        opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    assert [output.name for output in session.get_outputs()] == ["last_hidden_state"]
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = AutoModel.from_pretrained(MODEL, attn_implementation="eager").eval()

    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    sentence_model = SentenceTransformer(MODEL, device="cpu")
    sentence_model.max_seq_length = MAX_LENGTH

    post_rows, expected, pre_mismatches, post_mismatches, max_onnx_diff = [], [], 0, 0, 0.0
    longest = None
    for (text,) in mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl")):
        inputs = model_inputs(verbatim_pre, text)
        feed = feeds(inputs)
        if longest is None or feed["input_ids"].shape[1] > longest["input_ids"].shape[1]:
            longest = feed
        (output,) = session.run(["last_hidden_state"], feed)
        with torch.no_grad():
            reference = reference_model(**{name: torch.from_numpy(value) for name, value in feed.items()})
        reference = reference.last_hidden_state.numpy()
        max_onnx_diff = max(max_onnx_diff, float(np.abs(output - reference).max()))
        assert np.allclose(output, reference, atol=1e-4), text
        output = output.astype(np.float32).tobytes()
        attention_mask = inputs["attention_mask"]
        post_rows.append([mlprep.b64(output), mlprep.b64(attention_mask)])
        result = json.loads(verbatim_post.post(output, attention_mask))
        piped = sentence_model.encode(text, convert_to_numpy=True).tolist()
        agrees = close(result, piped, rtol=1e-4, atol=1e-5)
        cosine = float(np.dot(result, piped) / (np.linalg.norm(result) * np.linalg.norm(piped)))
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "cosine": cosine, "agrees": agrees})
        if not agrees:
            print("pipeline differs:", repr(text), cosine)
        if model_inputs(port_pre, text) != inputs:
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        if not close(json.loads(port_post.post(output, attention_mask)), result):
            post_mismatches += 1
            print("port post differs:", repr(text))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    short = feeds(model_inputs(port_pre, "This is an example sentence"))
    print(f"ONNX vs torch max abs diff {max_onnx_diff:.2e}")
    print(f"ONNX size {os.path.getsize(onnx_path) / 1e6:.1f} MB, onnxruntime 1 thread "
          f"{single_thread_seconds(onnx_path, short) * 1000:.1f} ms per call ({short['input_ids'].shape[1]} tokens), "
          f"{single_thread_seconds(onnx_path, longest) * 1000:.1f} ms ({longest['input_ids'].shape[1]} tokens); "
          f"inputs/post.jsonl {os.path.getsize(os.path.join(CASE, 'inputs/post.jsonl')) / 1e6:.2f} MB")
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)} "
          f"(min cosine {min(e['cosine'] for e in expected):.7f}), port pre differs on {pre_mismatches}, "
          f"port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
