# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The battery of one connector (bazel/conn_test.bzl, conntest-<Name>, in a Firecracker VM or with the local Docker):
run_conntest.py <image tarball>... -- <arguments of conntest>

`conntest` (nes-conn-test/runner/src/conntest_runner/cli.py) as it is, with Bazel's runner image (--image
nes-conntest-runner:bazel in the arguments, bazel/conntest/BUILD.bazel) instead of the development image. The image
tarballs are loaded first: the runner image, and in a VM, which cannot pull, the services' images. This script runs the
CLI with Bazel's Python: the VMs have no python3.

Under bazel coverage, the harness in the runner container writes its profiles into the runner's directory of the
mounted repo (LLVM_PROFILE_FILE of the image); afterwards they go to COVERAGE_DIR, or, as the VM has none, to the test's
outputs, which in_vm.sh moves there.
"""

import os
import shutil
import subprocess
import sys
from pathlib import Path

RUNNER = Path.cwd() / "nes-conn-test" / "runner"
sys.path.insert(0, str(RUNNER / "src"))

from conntest_runner.cli import _RUNNER_DIR  # noqa: E402
from conntest_runner.cli import main as conntest  # noqa: E402


def main():
    argv = sys.argv[1:]
    split = argv.index("--")
    images, arguments = argv[:split], argv[split + 1:]
    for image in images:
        subprocess.run(["docker", "load", "-q", "-i", image], check=True, stdout=subprocess.DEVNULL)
    status = conntest(arguments)

    # The runner's directory as the container sees it: the one of the repo that conntest mounts (outside a VM, through
    # the runfiles' symlinks, the source tree).
    profiles = _RUNNER_DIR / "conntest-profiles"
    if os.environ.get("COVERAGE_DIR") and profiles.is_dir():
        target = Path(os.environ["COVERAGE_DIR"])
        if not target.is_dir():
            target = Path(os.environ["TEST_UNDECLARED_OUTPUTS_DIR"]) / "profiles"
        target.mkdir(parents=True, exist_ok=True)
        for profile in profiles.glob("*.profraw"):
            shutil.copy(profile, target)
    shutil.rmtree(profiles, ignore_errors=True)
    return status


if __name__ == "__main__":
    sys.exit(main())
