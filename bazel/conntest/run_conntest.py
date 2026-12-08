# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The battery of one connector in a Firecracker VM (bazel/conn_test.bzl, conntest-<Name>-vm), without the runner
container: run_conntest.py --plugin <Name> --harness <file> [--image <tarball>]... [-- <pytest arguments>]

`conntest run` (nes-conn-test/runner/src/conntest_runner/cli.py) starts the connector's services and runs pytest in a
runner container from the development image, on the services' network. Here pytest runs in this process, with Bazel's
Python and packages, and the harness is a process of the test (coverage needs nothing else). The steps of `conntest
run` otherwise:

1. The services: the connector's conn-test/compose.yaml, and toxiproxy if a scenario of the connector needs the fault
   proxy. The VM cannot pull: the images are tarballs (--image).
2. The names: the tests reach the services by their compose names (kafka:9092, toxiproxy:8474), and the containers
   reach the runner by its host name (the TCP loaders give out gethostbyname(gethostname())). /etc/hosts maps the
   services to their addresses and the VM's host name to the gateway of the services' network (the VM's own address
   there): the test is root in the VM.
3. pytest runs conformance/test_conformance.py with CONNTEST_PLUGIN, CONNTEST_DIR and CONNTEST_KIND.
"""

import argparse
import os
import socket
import subprocess
import sys
import uuid
from pathlib import Path

ROOT = Path.cwd()
RUNNER = ROOT / "nes-conn-test" / "runner"
sys.path.insert(0, str(RUNNER / "src"))

from conntest_runner.discovery import read_plugin_scenarios, registered_connectors  # noqa: E402
from conntest_runner.scenarios import scenario_needs_link  # noqa: E402


def log(message):
    print(f"[run_conntest] {message}", file=sys.stderr, flush=True)


def run(*command, **kwargs):
    return subprocess.run(command, check=kwargs.pop("check", True), text=True, **kwargs)


def map_names(compose, project):
    """/etc/hosts: the services' compose names, and the VM's host name at the gateway of the services' network (the VM
    maps it to 127.0.0.1, which the containers cannot reach)."""
    network = f"{project}_default"
    gateway = run("docker", "network", "inspect", network, "--format",
                  "{{range .IPAM.Config}}{{.Gateway}}{{end}}", stdout=subprocess.PIPE).stdout.strip()
    entries = [f"{gateway} {socket.gethostname()}"]
    for container in run(*compose, "ps", "-q", stdout=subprocess.PIPE).stdout.split():
        address, service = run("docker", "inspect", container, "--format",
                               '{{(index .NetworkSettings.Networks "%s").IPAddress}} '
                               '{{index .Config.Labels "com.docker.compose.service"}}' % network,
                               stdout=subprocess.PIPE).stdout.split()
        entries.append(f"{address} {service}")
    # The host name only at the gateway: getaddrinfo (socket.gethostbyname) returns every address of a name and
    # prefers 127.0.0.1.
    hostname = socket.gethostname()
    hosts = Path("/etc/hosts")
    lines = [" ".join(w for w in line.split() if w != hostname) for line in hosts.read_text().splitlines()]
    hosts.write_text("\n".join(entries + [line for line in lines if len(line.split()) > 1]) + "\n")
    log("names: " + ", ".join(entries))


def main():
    argv = sys.argv[1:]
    split = argv.index("--") if "--" in argv else len(argv)
    parser = argparse.ArgumentParser()
    parser.add_argument("--plugin", required=True)
    parser.add_argument("--harness", required=True)
    parser.add_argument("--image", action="append", default=[])
    args = parser.parse_args(argv[:split])
    pytest_args = argv[split + 1:]

    connector = registered_connectors(ROOT)[args.plugin]
    harness = (ROOT / args.harness).resolve()
    for image in args.image:
        run("docker", "load", "-q", "-i", str(ROOT / image), stdout=subprocess.DEVNULL)

    # Under bazel coverage: the harness's profiles. The VM has no COVERAGE_DIR: they go to the test's outputs, which
    # in_vm.sh moves to COVERAGE_DIR.
    if os.environ.get("COVERAGE_DIR"):
        profiles = Path(os.environ["COVERAGE_DIR"])
        if not profiles.is_dir():
            profiles = Path(os.environ["TEST_UNDECLARED_OUTPUTS_DIR"]) / "profiles"
        profiles.mkdir(parents=True, exist_ok=True)
        os.environ["LLVM_PROFILE_FILE"] = f"{profiles}/%h-%p-%m.profraw"

    files = [f for f in [connector.conn_test_dir / "compose.yaml"] if f.is_file()]
    if any(scenario_needs_link(s.name) for s in read_plugin_scenarios(connector.conn_test_dir)):
        files.append(RUNNER / "toxiproxy.compose.yaml")
    project = f"conntest-{uuid.uuid4().hex[:12]}"
    compose = ["docker", "compose", *(a for f in files for a in ("-f", str(f))), "-p", project]
    status = 1
    try:
        if files:
            log(f"{args.plugin}: starting the services")
            run(*compose, "up", "-d", "--wait")
            map_names(compose, project)
        os.environ.update({
            "CONNTEST_PLUGIN": args.plugin,
            "CONNTEST_DIR": str(connector.conn_test_dir),
            "CONNTEST_KIND": str(connector.kind),
        })
        os.chdir(RUNNER)
        import pytest

        log(f"{args.plugin}: running pytest")
        status = pytest.main(["conformance/test_conformance.py", "-v", "-p", "no:cacheprovider",
                              f"--harness={harness}", *pytest_args])
    finally:
        if files:
            if status != 0:
                run(*compose, "ps", "-a", check=False)
                run(*compose, "logs", "--no-color", "--timestamps", check=False)
            run(*compose, "down", "-v", check=False)
    return int(status)


if __name__ == "__main__":
    sys.exit(main())
