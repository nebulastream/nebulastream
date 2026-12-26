# Nightly streaming benchmarks

NES Nightly resolves the exact source SHA and requests a benchmark for that
commit. The shared executable-image workflow publishes the shipped
`RelWithDebInfo` images under the full commit SHA and reuses an existing image
set when available. The listener captures worker and CLI version output for the report.
This configuration includes NES assertions and preconditions with WARN logging
by default. Each request records the x64 worker and CLI digests, the NES commit,
and the development image digest used to build the harness tools.

The listener on fat2 polls the allowlisted request, comment, and Nightly
workflows on `main` and processes them serially. It pulls the recorded images
and executes the suite using the
datasets and machine profile on fat2. The viewer bundle, raw results and
diagnostics stay on fat2. The listener dispatches **Report streaming
benchmark** with the commit, shipped image digests and statuses. The listener
validates the request and reports rejections through the same workflow. The
workflow publishes a GitHub run summary and alerts Zulip on scheduled failures. A
request made from a PR also receives a result comment.

## Request a run

- Use **Request streaming benchmark** on `main` to benchmark a branch in this
  repository. Select the harness suite by name, or supply raw workload JSON
  for an ad hoc request.
- Repository members and collaborators with write access can comment
  `/benchmark` on an open same-repository PR targeting `main`. Every PR request
  compares the pinned head with saved results from the latest scheduled Nightly
  within 36 hours. Only the PR runs on fat2. The listener reports back on the PR.
  Comment `/benchmark help` to list the [workloads, metrics and tags](../../benchmarks/workloads.json).
  Use one workload ID or one or more `tag:NAME` selectors after the optional metric.
  All tags must match. Omitting the metric requests every supported metric for each match.

  | Comment | Requested stages |
  | --- | --- |
  | `/benchmark` | All nine latency stages followed by all four MST stages |
  | `/benchmark nexmark-q1` | Q1 latency and MST |
  | `/benchmark latency tag:join` | Q5 and Q8 latency |
  | `/benchmark tag:join tag:aggregation` | Q5 latency and MST |
  | `/benchmark mst tag:join` | Q5 MST |

  Help, invalid selectors and empty matches stop before the image build.
  The acknowledgement lists the requested stages. fat2 skips stages without
  comparable baseline measurements. Deploy the updated report workflow and listener before enabling
  PR requests, and collect a scheduled Nightly with MST to establish the first
  throughput baseline.
- Set `NIGHTLY_STREAMING_BENCHMARKS_ENABLED` to `true` to submit the harness's
  `nightly` suite from scheduled NES Nightly. Manual dispatch of **NES Nightly**
  can also request it. Suite definitions live in the harness, where the
  listener records the exact plan used for each run.

GitHub **Re-run jobs** creates a new request attempt when the upload job runs
again. Branch or PR head resolution can select a newer commit. The listener
queues each uploaded attempt once. Results and PR comments are identified by
both run ID and attempt.

GitHub summaries expose available latency percentiles, phase durations and
incomplete workloads. Raw results and viewer bundles are retained on fat2.
Scheduled failures and rejections notify Zulip.


## Deploy

The shared build uses the existing Docker Hub credentials. Give fat2 pull
access to the shipped worker and CLI images and the development image. Install
the listener from the private `nebulastream/nes-nightly-benchmarks` repository
using that repository's listener guide at `docs/benchmark-listener.md`. The
listener is implemented in `bench/benchmark_listener.py`. The guide documents the
accepted events, artifact contents, and report inputs.

The report accepts dispatches from `nes-benchmark-listener[bot]` and uses
the existing `PRBOT_API_KEY` secret for Zulip.

Test one manual request and confirm the digests, RelWithDebInfo metadata and exported
results before enabling the scheduled requests.
