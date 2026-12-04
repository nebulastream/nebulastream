# General Information

This design document proposes a narrow path to an easy NebulaStream deployment: versioned releases, a native package with a service unit, a tested path from an empty machine to a first query, and a clearer effective configuration.
Connections stay explicit: the coordinator knows where each worker is, and the user states addresses and endpoints.
"Zero config" means a working single-node development setup, not automatic discovery.
It contributes to the epic #2448 (areas `INSTALL`, `DEPLOY`, `CONFIG`, `RELEASE`) and builds on the standalone coordinator server of #2245.
Worker enrollment, admission and machine-derived defaults were part of an earlier draft; they are not proposed and are listed under "Not Proposed".

# The Problem

Today a worker is started with explicit addresses (`--grpc`, `--data_address`).
A person registers it with `CREATE WORKER 'host:8080' SET ('host:9090' AS DATA)` in `nes-repl` or lists it in a topology file for `nes-cli`.
`CREATE WORKER` accepts a DNS name, so DNS handles a changed IP and load balancing.
The coordinator is a library that each frontend starts itself (#2245), so no long-running component holds the workers.

The nightly workflow on `main` (`nightly.yml`, `create_executable_images.yml`) builds x64 and arm64 images and publishes `nes-worker`, `nes-cli`, `nes-repl` and `nes-repl-embedded` as multi-platform images with the tag `:latest`.
What is open:

- **P1. No versioned release.** Only `:latest` exists; a deployment cannot pin or roll back to a known version.
- **P2. No native package.** There is no package with a service unit for a node without a container runtime.
- **P3. The published image is not the tested one.** The end-to-end tests (`nes-systests/systest/remote-test/`) build a docker compose setup with workers and the CLI/REPL, but from images built on the machine that builds the tests, not from the published image.
- **P4. The source of a configuration value is invisible.** `nes-worker` logs every field with its effective value at start (`Loaded configuration:`), and `nes-repl` does the same for its optimizer configuration, but not whether a value came from the default, a file or a flag.
- **P5. No short alias for a worker.** A worker is addressed by `host:port`; only a short alias without the port is missing.
- **P6. Each frontend has its own catalog**, so no catalog outlives its frontend (#2245).

# Goals

- **G1.** Versioned images and a native package for x86-64 and arm64 (P1, P2).
- **G2.** A documented path from an empty machine to a first query, tested in CI against the published image (P3).
- **G3.** The effective configuration shows where each value comes from (P4).
- **G4.** Optionally, a short alias for a worker address (P5).
- **G5.** Manual registration and topology files keep working unchanged.

# Non-Goals

- **NG1.** Automatic discovery, enrollment or admission of workers (see "Not Proposed").
- **NG2.** Defaults derived from the machine: all cores, all memory.
- **NG3.** Starting or placing worker processes (that is the deployment layer: systemd, Podman, Kubernetes).
- **NG4.** OTA updates, image building, device certificates.
- **NG5.** Nodes that cannot reach the coordinator directly (NAT, relays).
- **NG6.** Coordinator high availability, mutual TLS, per-user authorization.
- **NG7.** Helm chart, DaemonSet, Kubernetes operator before a site asks.

# Alternatives

| | Approach | Assessment |
|---|---|---|
| A1 | Release tags and a native package, explicit addresses | **proposed**; small, no new component |
| A2 | Generated static topology (Ansible, Helm values) | works today for fleets that generate config; stays possible |
| A3 | Workers enroll with a long-running coordinator | not proposed; see "Not Proposed" |
| A4 | mDNS / DNS-SD discovery | multicast is often blocked; hard to debug in real deployments |
| A5 | Gossip / peer-to-peer membership | large new surface for a one-root tree |

Comparable systems also use explicit addresses and differ only in the direction of the connection:

| System | Direction | How the link is set |
| --- | --- | --- |
| Spark standalone | worker to master | `start-worker.sh spark://host:7077` |
| Flink standalone | TaskManager to JobManager | `jobmanager.rpc.address` plus a `workers` file |
| Kubernetes (kubeadm) | kubelet to API server | `kubeadm join <addr> --token ...` |
| Elasticsearch | node to seed nodes | `discovery.seed_hosts`; multicast discovery was removed in 2.0 |
| Consul | agent to servers | `retry_join` with static IPs or DNS names; cloud auto-join is optional |
| Prometheus | server to targets | the central server knows its targets (same direction as NES today) |

In these systems, "zero config" means a single-node development setup; production always needs explicit addresses.
The worker-to-coordinator direction is not possible yet, because the coordinator is not a persistent component.

# Related Work

- #2448 (epic Usability): goals `CONFIG`, `DEPLOY`, `INSTALL`, `RELEASE`. This design document is a concrete plan for `INSTALL`, `RELEASE` and part of `DEPLOY` and `CONFIG`.
- #2244 (epic Coordinator Extensions & Hardening) and #2245 (standalone `nes-server` shared by frontends): P6 is delivered by #2245.
- #2371 (design document: namespaces and sessions in the coordinator).

# Our Proposed Solution

## Defaults stay fixed and documented

The current defaults are deliberate: 4 worker threads (`number_of_worker_threads`) and 256 MiB of memory (`total_memory_in_bytes = 268435456`).
They suit small tests and are predictable.
Using all cores and all memory by default is not user friendly, for example on a shared development machine or a CI runner.
This proposal keeps predictable fixed defaults with a documented override.
The capacity given to NebulaStream is a decision of the user, not a measured fact.

A worker may report facts (version, architecture, cores) for display, for example in `SHOW WORKERS`.
The values that a worker uses stay explicit or fall back to the fixed defaults.

## Work packages

Sizes: S days, M weeks.

- **WP1 Versioned artifacts (M).** Add a release tag to the existing multi-platform image workflow. A simple date such as `december-2026` is enough; semver would require a decision about breaking changes first. Build a worker package (`.deb`) with a systemd unit (restart, memory and CPU limits) and a baked `/etc/nes/worker.yaml` that states the addresses explicitly.
  *Accept:* a clean Debian, Ubuntu and Raspberry Pi OS install starts the worker; restart works.
- **WP2 Tested first-query path (M).** Run the existing compose-based end-to-end test (`nes-systests/systest/remote-test/`) against the published image in addition to the locally built one, and document the steps from an empty machine to a first query.
  *Accept:* a CI job pulls the published images and runs a query across two workers.
- **WP3 Source of each configuration value (S).** Extend `Loaded configuration:` in `nes-worker` and the optimizer configuration log in `nes-repl` with the source of each value: default, file or flag.
  *Accept:* a test that sets one value per source and checks the log.
- **WP4 Worker alias (S, optional).** Let `CREATE WORKER` accept a short alias without the port.
  *Accept:* an alias and its address resolve to the same worker.
- **WP5 Coordinator service (tracked in #2245).** Not part of this proposal; it removes P6.

Goal coverage: G1 WP1 · G2 WP2 · G3 WP3 · G4 WP4 · G5 manual path unchanged.

## Verification

1. Install the package on clean arm64 and x86-64 machines; the service starts and restarts.
2. The published images run the compose end-to-end test.
3. The configuration log names the source of every value.
4. An alias and an address resolve to the same worker.
5. All existing tests that use manual registration pass unchanged.

# Not Proposed

An earlier draft proposed enrollment, admission and machine-derived defaults. They are not proposed here; the review does not see a need for them. They could be reconsidered if the coordinator becomes a persistent component and a concrete need appears.

- **Worker enrollment and auto-discovery.** The connection must be set up somewhere: either the coordinator knows where the worker is (status quo), or the worker knows where the coordinator is. The second option needs a persistent coordinator. Auto-discovery is risky and hard to debug; explicit addresses state who connects to whom.
- **Admission.** To register a worker, one needs access to the coordinator. We assume that the user who submits queries controls the coordinator, so that user already decides which workers take part. Admission becomes a problem only if workers can enroll themselves.
- **Identity independent of the address.** `CREATE WORKER` accepts a DNS name, which covers a changed IP and load balancing. A name that survives an address change without a DNS update would need enrollment.
- **Defaults derived from the machine and self-measured capacity.** See "Defaults stay fixed and documented".

# Open Questions

- Which registry, tag scheme and release cadence (a date tag is assumed)?
- Where does the arm64 package build run, and who owns it?
- Is a native package worth maintaining next to the images?
- Is a short worker alias needed, or is DNS enough?

# Sources and Further Reading

- Public README: Quick Start, "Start the client with a worker".
- `docs/development/packaging_docker_images.md`; `docs/guide/nebulastream-frontend.md`.
- `.github/workflows/nightly.yml`, `.github/workflows/create_executable_images.yml`.
- `nes-systests/systest/remote-test/`.
- Epic #2448 (Usability), epic #2244 and feature #2245 (coordinator), design document PR #2371 (sessions and namespaces).
