# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""The model card's pipeline("question-answering") on inputs/pre.jsonl, one JSON result per line on stdout.

transformers 5 (env.sh) has no question-answering pipeline, so prepare.py runs this script with transformers 4.57.6
(PIPELINE_PYTHON in prepare.py). Usage: python pipeline_reference.py inputs/pre.jsonl
"""

import json
import sys

from transformers import pipeline

question_answerer = pipeline("question-answering", model="distilbert/distilbert-base-cased-distilled-squad")

with open(sys.argv[1], encoding="utf-8") as file:
    for line in file:
        question, context = json.loads(line)
        result = question_answerer(question=question, context=context)
        print(json.dumps({"score": float(result["score"]), "start": int(result["start"]), "end": int(result["end"]),
                          "answer": result["answer"]}, ensure_ascii=False))
