# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Exports the model as a stock export, without a wrapper for NES: the inputs input_ids and attention_mask (int64, dynamic
batch and sequence length) and the output logits, as optimum or the transformers ONNX guide export it. query_stock.test runs
it with one VARSIZED field per tensor and unpadded token ids.

Run: source ../../env.sh && $ML_PYTHON stock_export.py
"""
import os
import sys

import torch
from transformers import AutoModelForSequenceClassification

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../tools"))
import mlprep  # noqa: E402

MODEL = "distilbert/distilbert-base-uncased-finetuned-sst-2-english"

model = AutoModelForSequenceClassification.from_pretrained(MODEL, attn_implementation="eager").eval()
example = {"input_ids": torch.tensor([[101, 2023, 2003, 2307, 102]]), "attention_mask": torch.ones(1, 5, dtype=torch.int64)}
path = os.path.join(mlprep.model_dir("text_sst2"), "model_stock.onnx")
torch.onnx.export(
    model,
    (example["input_ids"], example["attention_mask"]),
    path,
    input_names=["input_ids", "attention_mask"],
    output_names=["logits"],
    dynamic_axes={"input_ids": {0: "batch", 1: "sequence"}, "attention_mask": {0: "batch", 1: "sequence"}, "logits": {0: "batch"}},
    opset_version=17,
    dynamo=False)
print(path, os.path.getsize(path))
