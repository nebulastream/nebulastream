# Nightly streaming benchmarks

NES Nightly resolves the exact source SHA and requests a benchmark for that
commit. The shared executable-image workflow publishes the shipped
`RelWithDebInfo` images under the full commit SHA and reuses an existing image
set when available. It verifies executable version metadata before publishing.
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
  repository. For a standard request, the suite plan
  is read from `main` and its revision is recorded. Optional workload JSON can
  replace that plan with a custom workload accepted by the harness.
- Repository members and collaborators with write access can comment
  `/benchmark` on an open PR with a source branch in this repository. The
  request measures the PR head against the standard plan from `main`. The comment
  trigger has its own workflow and replies if the request cannot be enqueued.
- Set `NIGHTLY_STREAMING_BENCHMARKS_ENABLED` to `true` to submit the configured
  suite from scheduled NES Nightly. Manual dispatch of **NES Nightly** can
  also request it. `benchmarks/nightly.json` selects workloads, repetitions
  and standard latency timings. Paced trace workloads use their locally
  prepared replay durations. The host resolves the suite name to its machine
  profile, datasets and resource budgets.
- Nightly reads the suite file from the exact NES commit being measured.
  A manual dispatch targeting a commit that predates the file uses the suite
  from the dispatched workflow commit and records that SHA as `suite_revision`.

GitHub **Re-run jobs** creates a new request attempt when the upload job runs
again. Branch or PR head resolution can select a newer commit. The listener
queues each uploaded attempt once. Results and PR comments are identified by
both run ID and attempt.

GitHub summaries expose available latency percentiles, phase durations and
incomplete workloads. Raw results and viewer bundles are retained on fat2.
Scheduled failures and rejections notify Zulip.


## Compare a pull request

Comment `/benchmark compare` on an open same-repository PR targeting `main`.
The workflow checks repository write access and replies with the pinned PR
head SHA and a request link. Maintainers can also dispatch **Request streaming
benchmark** on `main` with `pr_number` and leave the custom workload blank.
Bare `/benchmark` still requests a single-revision benchmark.

CI builds or reuses only the PR head's shipped images. The listener on fat2
selects the most recent completed scheduled Nightly result for the same suite
from the last 36 hours, saves a copy of the baseline evidence, and measures
only the PR head. Comparison requests take priority over other queued
measurements after the current measurement finishes. If no suitable Nightly
baseline is available, the listener reports that before starting the PR run.

The report links both requests and shows the two commit SHAs, repetition
counts, and available median p50 and p95 deltas on the same PR. Missing or
incompatible evidence is inconclusive. The Nightly SHA can differ from the
PR target tip, so these deltas are advisory. Both viewer bundles stay on fat2.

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
