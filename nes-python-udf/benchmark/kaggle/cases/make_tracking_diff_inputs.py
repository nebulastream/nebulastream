# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Writes the inputs file of tracking_diff.py (generated/, not in git): the recording .bin as one base64 row.
Usage: python3 make_tracking_diff_inputs.py RECORDING.bin"""

import base64
import json
import os
import sys

out_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "generated")
os.makedirs(out_dir, exist_ok=True)
with open(sys.argv[1], "rb") as source, open(os.path.join(out_dir, "tracking_diff_inputs.jsonl"), "w") as out:
    out.write(json.dumps([{"b64": base64.b64encode(source.read()).decode()}]) + "\n")
