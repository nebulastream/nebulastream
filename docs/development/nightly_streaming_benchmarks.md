# Nightly streaming benchmarks

NES Nightly can run the
[standalone streaming benchmark harness](https://github.com/nebulastream/nes-nightly-benchmarks)
on a dedicated Linux x86-64 runner. The job passes the same full NES commit
SHA used by the rest of NES Nightly and pulls its x64, libstdc++, non-sanitized
development image. The harness records the NES commit, builds the worker and CLI
in Release mode, builds the benchmark tools, runs the configured suite, and
exports a viewer bundle.

The benchmark job checks out the harness at a fixed commit in
`.github/workflows/nightly-streaming-benchmarks.yml`. Update that pin when
adopting a newer tested harness revision.

## Runner setup

Provision Python 3.10+ with PyYAML, Git, Docker access, a machine profile,
and the datasets selected by the suite. Follow the
[harness provisioning guide](https://github.com/nebulastream/nes-nightly-benchmarks/blob/main/docs/nightly.md).
Keep the profile, suite, datasets, build directory, and results directory
outside the runner checkout.

In the NebulaStream repository, set the Actions secret
`BENCH_HARNESS_READ_TOKEN` to a fine-grained token with Contents read access
to the private `nebulastream/nes-nightly-benchmarks` repository. The token is
used for the harness checkout.

Set these Actions variables in the NebulaStream repository.

| Variable | Value |
| --- | --- |
| `BENCH_EXPECTED_HOSTNAME` | Short hostname of the dedicated runner |
| `BENCH_SUITE_CONFIG` | Absolute path to a provisioned suite YAML or JSON |
| `BENCH_BUILD_ROOT` | Existing build directory matching the machine profile's `storage.build_root` |
| `BENCH_RESULTS_ROOT` | Existing writable directory on the benchmark results disk |
| `BENCH_RUNNER_LABELS` | Optional JSON array of labels. Defaults to `["self-hosted", "linux", "X64", "fat2"]` |
| `BENCH_PYTHON` | Optional host Python executable, version 3.10 or newer. Defaults to `python3.10` |
| `NES_BUILD_JOBS` | Optional compile parallelism. Defaults to 2 |
| `NES_BUILD_TIMEOUT_SECONDS` | Optional timeout per configure or compile phase. Defaults to 7200 seconds |
| `NIGHTLY_TIMEOUT_MINUTES` | Optional job time limit, including build and export. Defaults to 1800 minutes |
| `NIGHTLY_STREAMING_BENCHMARKS_ENABLED` | Set to `true` after a successful manual run to include benchmarks in the scheduled NES Nightly |

In Actions, select **NES Nightly**, then **Run workflow**. Set `head_sha`
to the NES ref to test and enable `run_streaming_benchmarks`. The usual
nightly jobs still run. Reserve the benchmark host while measurements execute
and disable the standalone schedule if both repos target the same host.

The Actions job shows runner and suite validation, SDK image pull, benchmark
execution, and artifact upload as separate steps. During the run, the logs show
build progress and the active workload and repetition. The run summary reports
phase durations, workload statuses, and a link to the downloadable artifact.

The `streaming-benchmarks-<run-id>-<attempt>` artifact has the compact
results, revision records, and available diagnostics. Import
`bundle/bundle.json` into the harness viewer. Full run data stays in
`BENCH_RESULTS_ROOT/nes-nightly-<run-id>-<attempt>`. Builds stay under
`BENCH_BUILD_ROOT` and need normal disk retention.

NES Nightly runs in a public repository. Keep credentials and sensitive
values out of the suite and profile because run logs and artifacts are visible
to readers of the repository.

## On-demand streaming benchmarks

In Actions, select **On-demand Streaming Benchmark**, then **Run workflow**.
Set `nes_ref` to the NES branch, tag, or commit to build. Paste a
[custom workload request](https://github.com/nebulastream/nes-nightly-benchmarks/blob/1a18ff4b27283c5672fb6fbf278a69617bbe5bf4/docs/server-suite.md#run-a-custom-nes-workload)
as JSON into `workload_request`. The request specifies the query, provisioned
input dataset, output schema, and load. Include credentials in neither the
query nor the request.

This workflow resolves the NES commit and development image, then uses the
same runner, suite configuration, harness token, and artifact upload as the
nightly benchmark job. It runs only the requested benchmark. Open the job
summary to find the exported viewer bundle. The existing nightly entry point
continues to use the configured suite.
