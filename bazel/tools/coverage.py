#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Coverage of NebulaStream's C++ code, as the CI's CODE_COVERAGE (bazel run //:coverage):

    bazel run //:coverage                              # every test (//...)
    bazel run //:coverage -- //nes-common/...          # some tests
    bazel run //:coverage -- //... -- --config=remote  # flags after the second -- go to bazel coverage
    bazel run //:coverage -- --docker -- --config=remote  # and the Docker Compose suites, in Firecracker VMs

The Docker suites' binaries run in containers: run_bats.sh gives them a profile file in their working directory (a bind
mount) and collects the profiles. --docker adds the suites' -vm variants (tag docker-vm; Buildbarn only).

bazel coverage (.bazelrc: instrumentation, the combined lcov report) runs the tests; this script filters the report as
the CI's ccov-all-export (add_code_coverage_all_targets EXCLUDE): no tests (paths with tests/), no nes-conn-test, no
generated files. It writes bazel-bin/coverage.lcov (for Codecov) and prints the covered lines per component.
"""
import argparse
import collections
import os
import re
import subprocess
import sys
from pathlib import Path

EXCLUDE = re.compile(r"(^|/)tests/|^nes-conn-test/|^bazel-out/|^external/")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("targets", nargs="*", default=["//..."], help="the tests (default //...)")
    parser.add_argument("--output", default="bazel-bin/coverage.lcov", help="the filtered lcov report")
    parser.add_argument("--docker", action="store_true", help="also the Docker Compose suites (-vm, tag docker-vm)")
    # Everything after the first -- goes to bazel coverage, unparsed: argparse would take flags such as
    # --config=remote for targets.
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    args = parser.parse_args(argv[:split])
    bazel_flags = argv[split + 1:]
    root = Path(subprocess.run(["git", "rev-parse", "--show-toplevel"], text=True, stdout=subprocess.PIPE,
                               check=True).stdout.strip())
    os.chdir(root)
    bazel = os.environ.get("BAZEL", "bazel")
    targets = list(args.targets)
    if args.docker:
        query = subprocess.run([bazel, "query", 'attr(tags, "\\bdocker-vm\\b", tests(//...))'], text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True)
        targets += query.stdout.split()
    status = subprocess.run([bazel, "coverage", "--keep_going", *bazel_flags, "--", *targets]).returncode
    output_path = subprocess.run([bazel, "info", *bazel_flags, "output_path"], text=True, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL).stdout.strip()
    report = Path(output_path) / "_coverage" / "_coverage_report.dat"
    if not report.is_file():
        sys.exit(f"no coverage report ({report}): bazel coverage failed")

    kept, lines = [], collections.Counter()
    hit = collections.Counter()
    block, source = [], None
    for line in report.read_text().splitlines():
        block.append(line)
        if line.startswith("SF:"):
            source = line[3:]
        elif line.startswith("LF:"):
            lines[source] = int(line[3:])
        elif line.startswith("LH:"):
            hit[source] = int(line[3:])
        elif line == "end_of_record":
            if source and not EXCLUDE.search(source):
                kept += block
            block, source = [], None
    Path(args.output).write_text("\n".join(kept) + "\n")

    components = collections.defaultdict(lambda: [0, 0])
    for source in lines:
        if EXCLUDE.search(source):
            continue
        component = components[source.split("/")[0]]
        component[0] += hit[source]
        component[1] += lines[source]
    total = [sum(c[0] for c in components.values()), sum(c[1] for c in components.values())]
    for name, (h, n) in sorted(components.items(), key=lambda x: -x[1][1]):
        print(f"{100 * h / n if n else 0:5.1f}%  {h:7d} / {n:7d}  {name}")
    print(f"{100 * total[0] / total[1] if total[1] else 0:5.1f}%  {total[0]:7d} / {total[1]:7d}  total")
    print(f"coverage: report written to {args.output}" + ("" if status == 0 else f" (bazel coverage: exit status {status})"))
    return status


if __name__ == "__main__":
    sys.exit(main())
