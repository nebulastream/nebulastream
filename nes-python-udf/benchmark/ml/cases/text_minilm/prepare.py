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

Run: source ../../env.sh && ${ML_PYTHON% python} --with sentence-transformers==6.3.0 python prepare.py
(sentence-transformers is the official pipeline of the model; it is not in env.sh.)
- Exports the model as NES's MODEL_INFERENCE takes it: one float32 input [1, 256] (input_ids and attention_mask, padded to
  128) and one float32 output [1, 128, 385]: the token embeddings (384) with the attention mask appended as one more
  channel, so that the post UDF can do the model card's mean pooling.
- generated/vocab_bert_base_uncased.py: the model's vocabulary; it must be the bert-base-uncased vocabulary of text_sst2.
- inputs/post.jsonl: the outputs of the exported model (onnxruntime) on the verbatim pre-processing of inputs/pre.jsonl.
- expected/e2e.jsonl: per input, the sentence-transformers embedding (max_seq_length 128, as the UDFs) and whether
  pre + ONNX + verbatim post gives it.
- Prints where the port differs from the verbatim level (in CPython).
"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

import numpy as np  # noqa: E402
import torch  # noqa: E402
from sentence_transformers import SentenceTransformer  # noqa: E402
from transformers import AutoModel, AutoTokenizer  # noqa: E402

CASE = os.path.dirname(os.path.abspath(__file__))
MODEL = "sentence-transformers/all-MiniLM-L6-v2"
MAX_LENGTH = 128
HIDDEN = 384


class SingleTensor(torch.nn.Module):
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, x):
        ids = x[:, :MAX_LENGTH].to(torch.int64)
        mask = x[:, MAX_LENGTH:].to(torch.int64)
        embeddings = self.model(input_ids=ids, attention_mask=mask).last_hidden_state
        return torch.cat([embeddings, mask.unsqueeze(-1).to(torch.float32)], dim=-1)


def close(a, b, rtol=1e-5, atol=1e-6):
    a, b = np.asarray(a, dtype=np.float64), np.asarray(b, dtype=np.float64)
    return a.shape == b.shape and bool(np.allclose(a, b, rtol=rtol, atol=atol))


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL)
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
    verbatim_pre = mlprep.load_case_module(CASE, "verbatim_pre")
    # A real input: tracing records the control flow of this example (an all-zero mask takes other paths).
    example = torch.from_numpy(np.frombuffer(verbatim_pre.pre("a b c"), dtype=np.float32).copy()).reshape(1, -1)
    torch.onnx.export(SingleTensor(model), (example,), onnx_path, input_names=["x"], output_names=["embeddings_and_mask"],
                      opset_version=17, dynamo=False)
    session = mlprep.onnx_session(onnx_path)
    # The export changes the state of the traced model, so the torch reference is a fresh instance.
    reference_model = SingleTensor(AutoModel.from_pretrained(MODEL, attn_implementation="eager").eval())

    verbatim_post = mlprep.load_case_module(CASE, "verbatim_post")
    port_pre = mlprep.load_case_module(CASE, "port_pre")
    port_post = mlprep.load_case_module(CASE, "port_post")
    sentence_model = SentenceTransformer(MODEL, device="cpu")
    sentence_model.max_seq_length = MAX_LENGTH

    post_rows, expected, pre_mismatches, post_mismatches = [], [], 0, 0
    for (text,) in mlprep.read_rows(os.path.join(CASE, "inputs/pre.jsonl")):
        tensor = verbatim_pre.pre(text)
        output = mlprep.run_onnx(session, tensor, (1, 2 * MAX_LENGTH))
        with torch.no_grad():
            reference = reference_model(torch.from_numpy(np.frombuffer(tensor, dtype=np.float32).copy()).reshape(1, -1))
        assert np.allclose(np.frombuffer(output, dtype=np.float32), reference.numpy().ravel(), atol=1e-4), text
        post_rows.append([mlprep.b64(output)])
        result = json.loads(verbatim_post.post(output))
        piped = sentence_model.encode(text, convert_to_numpy=True).tolist()
        agrees = close(result, piped, rtol=1e-4, atol=1e-5)
        cosine = float(np.dot(result, piped) / (np.linalg.norm(result) * np.linalg.norm(piped)))
        expected.append({"input": text, "pipeline": piped, "pre_onnx_post": result, "cosine": cosine, "agrees": agrees})
        if port_pre.pre(text) != tensor:
            pre_mismatches += 1
            print("port pre differs:", repr(text))
        if not close(json.loads(port_post.post(output)), result):
            post_mismatches += 1
            print("port post differs:", repr(text))
    mlprep.write_rows(os.path.join(CASE, "inputs/post.jsonl"), post_rows)
    mlprep.write_rows(os.path.join(CASE, "expected/e2e.jsonl"), expected)
    print(f"{len(expected)} inputs, pipeline agrees on {sum(e['agrees'] for e in expected)} "
          f"(min cosine {min(e['cosine'] for e in expected):.7f}), port pre differs on {pre_mismatches}, "
          f"port post differs on {post_mismatches}")


if __name__ == "__main__":
    main()
