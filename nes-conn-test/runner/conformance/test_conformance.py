# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The conformance battery of one connector: one test per scenario and matched config."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from conntest_runner.config_rewrite import apply_overrides
from conntest_runner.datamodel import SinkModel, SourceModel
from conntest_runner.discovery import Kind, PluginEntry, binding_problems, discover_plugin, resolve_configs
from conntest_runner.endpoint import split_endpoint
from conntest_runner.harness import Sink, Source
from conntest_runner.link import Link
from conntest_runner.naming import unique_token
from conntest_runner.scenarios import (
    SinkCtx,
    SourceCtx,
    get_scenario,
    get_spec,
    run_case,
    scenario_needs_link,
    scenario_names,
)

if any(variable not in os.environ for variable in ("CONNTEST_PLUGIN", "CONNTEST_DIR", "CONNTEST_KIND")):
    raise RuntimeError("run the battery through `conntest run`, which sets CONNTEST_PLUGIN, CONNTEST_DIR and CONNTEST_KIND")
_PLUGINS = [discover_plugin(os.environ["CONNTEST_PLUGIN"], Path(os.environ["CONNTEST_DIR"]), Kind(os.environ["CONNTEST_KIND"]))]

# Each binding defect fails once in its own test, and the defective scenario is left out of the cases.
_BINDING_PROBLEMS = [
    bp
    for plugin in _PLUGINS
    for bp in binding_problems(plugin, known_scenarios=set(scenario_names()))
]
_BROKEN_SCENARIOS = {
    (bp.plugin, bp.scenario) for bp in _BINDING_PROBLEMS if bp.scenario is not None
}

# The harness runs with this buffer size, and N buffers of data are N times it.
_BUFFER_SIZE = 4096
# The engine runs the sink on this many worker threads.
# Concurrent calls are where a sink's races are, so every sink scenario makes them.
_SINK_THREADS = 8
# One fixed seed keeps every run replayable.
_DEFAULT_SEED = 1
# Linux's default ephemeral port range starts here.
_EPHEMERAL_PORTS_START = 32768


def _buffers(scenario) -> int | None:
    """The binding's buffer count, or else the scenario's default."""
    if scenario.n_buffers is not None:
        return scenario.n_buffers
    return get_spec(scenario.name).default_buffers


def _render_config(loader, config_path: Path, *, endpoint: str, target: str, out_dir: Path) -> Path:
    text = config_path.read_text(encoding="utf-8")
    rendered = apply_overrides(text, loader.config_overrides(target=target, endpoint=endpoint))
    out = out_dir / "config.nesql"
    out.write_text(rendered, encoding="utf-8")
    return out


def _cases() -> list:
    params = []
    for plugin in _PLUGINS:
        for scenario in plugin.scenarios:
            if (plugin.name, scenario.name) in _BROKEN_SCENARIOS:
                continue
            # The seed is fixed, so N in the test id is enough to reproduce a failure.
            n_buffers = _buffers(scenario)
            gen_suffix = f"-N{n_buffers}" if n_buffers is not None else ""
            for spec in scenario.configs:
                for config_path in resolve_configs(plugin.conn_test_dir, [spec.glob]):
                    params.append(
                        pytest.param(
                            plugin,
                            scenario,
                            config_path,
                            spec.expect,
                            id=f"{scenario.name}-{plugin.name}-{config_path.stem}{gen_suffix}",
                        )
                    )
    return params


@pytest.mark.parametrize(
    "problem",
    [pytest.param(bp, id=f"{bp.plugin}-{bp.scenario or 'plugin'}") for bp in _BINDING_PROBLEMS],
)
def test_scenario_binding_is_valid(problem) -> None:
    pytest.fail(problem.message)


@pytest.mark.parametrize(("plugin", "scenario", "config_path", "expect"), _cases())
def test_scenario(
    plugin: PluginEntry,
    scenario,
    config_path: Path,
    expect,
    harness_binary: Path,
    tmp_path: Path,
    worker_id: str,
) -> None:
    loader = plugin.loader_cls(plugin.endpoint, **scenario.loader_args)
    target = "conntest_" + unique_token(
        test_id=config_path.stem, scenario=scenario.name, worker_id=worker_id
    )

    connector_endpoint = loader.dead_endpoint if scenario.name == "bad_endpoint" else loader.endpoint
    if connector_endpoint is None:
        pytest.fail(f"{plugin.name} has no compose service, so its loader must set its endpoint")
    link = None
    if scenario_needs_link(scenario.name):
        name = f"conntest-{plugin.name}-{worker_id}".lower()
        upstream, listen_port = connector_endpoint, 0
        if loader.link_port is not None:
            if loader.link_port >= _EPHEMERAL_PORTS_START:
                pytest.fail(f"{plugin.name}'s link port {loader.link_port} is in the ephemeral range, which toxiproxy's own connections use")
            # The service gives out the proxy's address with this port, so the proxy listens on that port number.
            # Parallel pytest workers would all bind it.
            if worker_id != "master":
                pytest.fail(f"{plugin.name}'s link port needs the battery to run one test at a time, not in pytest-xdist workers")
            host, _ = split_endpoint(connector_endpoint)
            upstream, listen_port = f"{host}:{loader.link_port}", loader.link_port
        link = Link(name=name, upstream=upstream, listen_port=listen_port).create()
        connector_endpoint = link.endpoint
    cfg_file = _render_config(loader, config_path, endpoint=connector_endpoint, target=target, out_dir=tmp_path)
    n_buffers = _buffers(scenario)
    # Kept next to the config and the data, so a failed case has all of its artifacts in one place.
    harness_args = {"harness": harness_binary, "config": cfg_file, "log_path": tmp_path / "harness.log"}

    try:
        if plugin.kind == Kind.SINK:
            input_path = tmp_path / "input.jsonl"
            with Sink(
                extra_args=[f"--input-path={input_path}", f"--buffer-size={_BUFFER_SIZE}", f"--threads={_SINK_THREADS}"],
                **harness_args,
            ) as sink:
                schema = sink.bind()
                sink_model = SinkModel(schema)
                rows = sink_model.make_rows(n_buffers, _DEFAULT_SEED, _BUFFER_SIZE) if n_buffers is not None else []
                # The rows are generated for the schema of the BIND reply, so the input is written after BIND and LOAD reads it.
                input_path.write_bytes(sink_model.encode(rows))
                buffers = sink.load().n_buffers
                ctx = SinkCtx(
                    loader=loader,
                    data=sink_model,
                    target=target,
                    sink=sink,
                    buffers=buffers,
                    rows=rows,
                    schema=schema,
                    args=scenario.args,
                    link=link,
                    loss=expect.loss,
                )
                run_case(get_scenario(scenario.name), ctx, expect)
        else:
            observed_path = tmp_path / "observed.jsonl"
            with Source(
                observed_path=observed_path,
                extra_args=[f"--observed-path={observed_path}", f"--buffer-size={_BUFFER_SIZE}"],
                **harness_args,
            ) as source:
                schema = source.bind()
                source_model = SourceModel(schema)
                ctx = SourceCtx(
                    loader=loader,
                    data=source_model,
                    target=target,
                    source=source,
                    rows=source_model.make_rows(n_buffers, _DEFAULT_SEED, _BUFFER_SIZE) if n_buffers is not None else [],
                    schema=schema,
                    args=scenario.args,
                    link=link,
                )
                run_case(get_scenario(scenario.name), ctx, expect)
    finally:
        # After the harness has stopped, so the connector never sees the proxy vanish mid-scenario.
        if link is not None:
            link.cleanup()
