# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Writes one codon_diff.py case per UDF of the benchmark suite (cases/benchmark.json, made by sample_benchmark_inputs.py):
the UDF's module or body with a header of its types and input rows.

Usage: gen_benchmark_cases.py OUTPUT_DIR
"""

import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    output = sys.argv[1]
    os.makedirs(output, exist_ok=True)
    cases = json.load(open(os.path.join(HERE, "cases", "benchmark.json"), encoding="utf-8"))
    for case in cases:
        header = [f"# codon-fuzz: entry={case['entry']} args={','.join(case['args'])} returns={case['returns']}"]
        if case["rows"] is not None:
            header.append(f"# codon-fuzz-rows: {case['rows']}")
        if case["inputs"]:
            header.append("# codon-fuzz-inputs: " + json.dumps(case["inputs"], ensure_ascii=False))
        if "module" in case:
            header.append("# codon-fuzz-import-path: " + os.path.dirname(os.path.dirname(case["module"])))
            source = open(os.path.join(REPO, case["module"]), encoding="utf-8").read()
        else:
            source = case["source"]
        with open(os.path.join(output, case["name"] + ".py"), "w", encoding="utf-8") as out:
            out.write("\n".join(header) + "\n" + source)
    print(f"{len(cases)} cases")


if __name__ == "__main__":
    main()
