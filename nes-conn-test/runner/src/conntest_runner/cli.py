# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The ``conntest`` command.

``run`` starts each connector's compose stack, runs pytest in a runner container on the stack's network,
and tears the stack down.
A connector without a ``compose.yaml`` gets a stack of only the runner.
The fault proxy joins the stack when the connector binds a scenario that needs it.
This module uses only the stdlib, because pytest and the connectors' dependencies are installed in the runner.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import uuid
from pathlib import Path
from typing import NoReturn

from conntest_runner.discovery import RegisteredConnector, read_plugin_scenarios, registered_connectors
from conntest_runner.scenarios import scenario_needs_link

_RUNNER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _RUNNER_DIR.parents[1]
_RUNNER_COMPOSE = _RUNNER_DIR / "runner.compose.yaml"
_TOXIPROXY_COMPOSE = _RUNNER_DIR / "toxiproxy.compose.yaml"

# Where the runner container sees the harness binary. _compose_env passes it to runner.compose.yaml, which mounts it there.
_CONTAINER_HARNESS = "/opt/conntest/conntest-harness"

# pytest's exit code for "no tests collected".
# A user selector that deselects every test of one connector is not a failure.
_PYTEST_EXIT_NO_TESTS = 5

# uv runs pytest in the venv of the root pyproject.toml; --all-packages adds every connector's dependencies.
# The development image names its venv in UV_PROJECT_ENVIRONMENT. The default is resolved in the container, not by compose,
# because compose would substitute the host's environment. Without the variable, uv would create .venv in the mounted repo.
_RUN_PYTEST = (
    "bash",
    "-c",
    'export UV_PROJECT_ENVIRONMENT="${UV_PROJECT_ENVIRONMENT:-/tmp/nes-venv}"; exec uv run --frozen --all-packages pytest "$@"',
    "bash",
)


def _log(msg: str) -> None:
    print(f"[conntest] {msg}", file=sys.stderr, flush=True)


def _die(msg: str) -> NoReturn:
    print(f"conntest: {msg}", file=sys.stderr, flush=True)
    raise SystemExit(2)


def _connectors() -> dict[str, RegisteredConnector]:
    return registered_connectors(_REPO_ROOT)


def _harness(args: argparse.Namespace) -> Path:
    """The harness binary: --harness, or where a CMake build dir (--build-dir) puts it."""
    harness = Path(args.harness) if args.harness else Path(args.build_dir) / "nes-conn-test" / "conntest-harness"
    if not harness.is_file():
        _die(f"conntest-harness not built at {harness}; build the conntest-harness target")
    return harness.resolve()


def _resolve_image(explicit: str | None) -> str:
    """Inside a development container, the runner reuses that container's image,
    so the harness runs against the toolchain that it was built with.
    The image is found through the hostname, as in cmake/CheckTestUtilities.cmake.
    """
    if image := explicit or os.environ.get("NES_DEV_IMAGE"):
        return image
    if Path("/.dockerenv").exists():
        proc = subprocess.run(
            ["docker", "inspect", "--format={{.Config.Image}}", os.uname().nodename],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    _die("cannot determine the development image; pass --image or set NES_DEV_IMAGE")


def _host_path(path: Path) -> str:
    """The path of a file for the docker daemon: inside the repo, relative to ``HOST_NEBULASTREAM_ROOT``, which gives the
    repo's path on the docker host when this process runs in a container that mounts the repo elsewhere."""
    host_root = os.environ.get("HOST_NEBULASTREAM_ROOT")
    if host_root:
        try:
            return str(Path(host_root) / path.relative_to(_REPO_ROOT))
        except ValueError:
            pass
    return str(path)


def _compose_env(image: str, harness: Path) -> dict[str, str]:
    """The runner mounts the repo at the path that this process sees, and the harness binary at _CONTAINER_HARNESS.

    The harness needs no file of the build dir.
    """
    env = os.environ.copy()
    env["HOST_NEBULASTREAM_ROOT"] = os.environ.get("HOST_NEBULASTREAM_ROOT") or str(_REPO_ROOT)
    env["CONNTEST_CONTAINER_REPO"] = str(_REPO_ROOT)
    env["CONNTEST_HARNESS"] = _host_path(harness)
    env["CONNTEST_CONTAINER_HARNESS"] = _CONTAINER_HARNESS
    env["CONNTEST_DEV_IMAGE"] = image
    env["CONNTEST_HOST_UID"] = str(os.getuid())
    env["CONNTEST_HOST_GID"] = str(os.getgid())
    return env


def _data_services(base: list[str], env: dict[str, str]) -> list[str]:
    proc = subprocess.run([*base, "config", "--services"], env=env, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        _die(f"docker compose config failed:\n{proc.stderr}")
    return [s for s in proc.stdout.split() if s != "runner"]


def _run_connector(
    plugin: str,
    connector: RegisteredConnector,
    *,
    env: dict[str, str],
    pytest_args: list[str],
) -> int:
    conn_test_dir = connector.conn_test_dir
    container_conn_test_dir = f"{env['CONNTEST_CONTAINER_REPO']}/{conn_test_dir.relative_to(_REPO_ROOT).as_posix()}"
    # A connector without a compose.yaml has no service, and the stack is only the runner.
    composes = [f for f in (conn_test_dir / "compose.yaml", _RUNNER_COMPOSE) if f.is_file()]
    if any(scenario_needs_link(s.name) for s in read_plugin_scenarios(conn_test_dir)):
        composes.append(_TOXIPROXY_COMPOSE)
    base = ["docker", "compose", *(a for f in composes for a in ("-f", str(f))), "-p", f"conntest-{uuid.uuid4().hex}"]
    try:
        rc = 0
        if services := _data_services(base, env):
            _log(f"{plugin}: starting the data service(s)")
            rc = subprocess.run([*base, "up", "-d", "--wait", *services], env=env, check=False).returncode
        if rc == 0:
            _log(f"{plugin}: running pytest in the runner")
            args = ["conformance/test_conformance.py", "-v", f"--harness={_CONTAINER_HARNESS}", *pytest_args]
            run = [
                *base,
                *("run", "--rm", "-T", "--no-deps"),
                *("-e", f"CONNTEST_PLUGIN={plugin}"),
                *("-e", f"CONNTEST_DIR={container_conn_test_dir}"),
                *("-e", f"CONNTEST_KIND={connector.kind}"),
                "runner",
            ]
            rc = subprocess.run([*run, *_RUN_PYTEST, *args], env=env, check=False).returncode
            if rc == _PYTEST_EXIT_NO_TESTS and pytest_args:
                _log(f"{plugin}: no test matched the selector")
                return 0
        if rc != 0:
            _log(f"{plugin}: failed (rc={rc}); container states and logs follow")
            subprocess.run([*base, "ps", "-a"], env=env, check=False)
            subprocess.run([*base, "logs", "--no-color", "--timestamps"], env=env, check=False)
        return rc
    finally:
        subprocess.run([*base, "down", "-v"], env=env, check=False)


def _cmd_run(args: argparse.Namespace) -> int:
    connectors = _connectors()
    if args.plugin is not None:
        if args.plugin not in connectors:
            _die(f"--plugin {args.plugin!r} has no conn-test/loader.py; connectors: {', '.join(connectors) or 'none'}")
        connectors = {args.plugin: connectors[args.plugin]}
    image = _resolve_image(args.image)
    harness = _harness(args)
    env = _compose_env(image, harness)
    _log(f"runner image {image}, harness {harness}")
    failed = [
        plugin
        for plugin, connector in connectors.items()
        if _run_connector(plugin, connector, env=env, pytest_args=args.pytest_args) != 0
    ]
    if failed:
        _log(f"failed: {', '.join(failed)}")
        return 1
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    for plugin, connector in _connectors().items():
        names = dict.fromkeys(s.name for s in read_plugin_scenarios(connector.conn_test_dir))
        print(f"{plugin}: {', '.join(names)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    own, pytest_args = (raw[: raw.index("--")], raw[raw.index("--") + 1 :]) if "--" in raw else (raw, [])

    parser = argparse.ArgumentParser(prog="conntest", description="run the connection-test battery")
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="run the battery (all connectors, or one); `-- ARGS` go to pytest")
    harness = run.add_mutually_exclusive_group(required=True)
    harness.add_argument("--harness", help="the conntest-harness binary")
    harness.add_argument("--build-dir", help="CMake build dir holding nes-conn-test/conntest-harness")
    run.add_argument("--plugin", default=None, help="only this connector, e.g. TCPSource")
    run.add_argument("--image", default=None, help="development image for the runner container")
    run.set_defaults(func=_cmd_run)
    listing = sub.add_parser("list", help="list the connectors and their scenarios")
    listing.set_defaults(func=_cmd_list)

    args = parser.parse_args(own)
    args.pytest_args = pytest_args
    rc: int = args.func(args)
    return rc
