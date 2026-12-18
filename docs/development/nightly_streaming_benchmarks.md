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

Manually dispatch **Request streaming benchmark** on `main` and fill in
`pr_number`. Leave the custom workload input blank. The request must target an
open PR with its source branch in the NES repository. The workflow records the
target branch and PR head SHAs, then packages the shipped worker and CLI digests
for both. It uses `benchmarks/nightly.json` from `main` as one
versioned latency plan for the pair.

The listener runs both revisions sequentially in one queue entry, using the
same suite, harness revision and tools image. The report posts median
per-repetition p50 and p95 deltas and sample coverage. It identifies a target SHA
outside the head ancestry and labels any outcome inconclusive until a
regression threshold has been calibrated. The bundles and `comparison.md`
remain in the request directory on fat2. The existing `/benchmark` comment
triggers the single-revision benchmark.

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
