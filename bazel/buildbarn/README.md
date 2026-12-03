# Buildbarn: remote cache and remote execution for Bazel

This directory deploys [Buildbarn](https://github.com/buildbarn) with Docker on our servers. Buildbarn implements
Bazel's Remote Execution API: Bazel sends actions to Buildbarn's workers, and every result goes into a shared cache, for
CI and for every developer. The configuration follows Buildbarn's reference deployment
([bb-deployments](https://github.com/buildbarn/bb-deployments), `docker-compose`, images of 2026-11-02).

## The services

| Group | Service | What it does | Needs |
|---|---|---|---|
| `bb_frontend` | `bb-storage` as frontend | The endpoint for Bazel (port 8980): storage requests go to the storage shards, executions to the scheduler | little |
| `bb_scheduler` | `bb-scheduler` | Queues the actions for the workers (8982 from the frontend, 8983 from the workers) | little |
| `bb_storage` | `bb-storage` | One shard of the content-addressable storage (inputs and outputs of actions) and of the action cache (8981) | fast disk: `bb_storage_cas_gib` (default 300 GiB) |
| `bb_workers` | `bb-worker`, `bb-runner` | Run the actions, in the image `bb_runner_image` (Ubuntu 26.04), without network | cores, memory, a fast disk for the build directory and a cache (`bb_worker_cache_gib`, default 50 GiB) |

A host can be in several groups. The frontend and the scheduler can share a host. The storage can share hosts with
workers. Each host keeps its data in `bb_root`, by default next to its `docker-root` (`/data-2/docker` ->
`/data-2/buildbarn`). A worker runs `bb_worker_concurrency` actions at once: by default its cores, at most one action per
3 GiB of memory.

## The inventory

Add the groups to the inventory (`gh-ci-server2.yml`), with hosts that are already in it, for example:

```yaml
    buildbarn:
      children:
        bb_frontend:
          hosts:
            bc31:
        bb_scheduler:
          hosts:
            bc31:
        bb_storage:
          hosts:
            bc32:
            bc33:
        bb_workers:
          hosts:
            bc34:
            bc36:
            bc37:
            # ... more x86_64 hosts
```

The workers must be x86_64 hosts: the build targets Linux x86_64 (`//bazel/platforms:remote_linux_x86_64`). Override a
default per host or group, e.g. `bb_storage_cas_gib: 1000` for a storage host with a large disk. The hosts must reach
each other on the ports above (the addresses are their `ansible_host`).

## Deploy

```bash
ansible-playbook -i gh-ci-server2.yml bazel/buildbarn/site.yml
```

The playbook writes the configuration of each host into `bb_root/config` and starts the services of its groups with
`docker compose` (project `buildbarn`). Run it again after a change; it restarts the services whose configuration
changed. Without Ansible: `uvx --from ansible-core ansible-playbook ...`.

## Use it from Bazel

Set the endpoint in `user.bazelrc` (not in git):

```
build:remote --remote_executor=grpc://sr630-wn-a-31.dima.tu-berlin.de:8980
build:remote-cache --remote_cache=grpc://sr630-wn-a-31.dima.tu-berlin.de:8980
```

Then:

```bash
bazel build --config=remote //nes-systests/systest        # the actions run on the workers
bazel build --config=remote-cache //nes-systests/systest  # the actions run locally, the results are shared
```

From outside the cluster network, forward the port through the jump host first:

```bash
ssh -N -L 8980:sr630-wn-a-31.dima.tu-berlin.de:8980 <ldap-user>@sr630-wn-a-01.dima.tu-berlin.de
# and use grpc://localhost:8980
```

## Try it locally

`local/inventory.yml` puts every group on the local machine (data in `bb_root`, small sizes):

```bash
ansible-playbook -i bazel/buildbarn/local/inventory.yml bazel/buildbarn/site.yml
# user.bazelrc: build:remote --remote_executor=grpc://localhost:8980
bazel build --config=remote //nes-common:all
```

This starts the containers. `--skip-tags start` only writes the configuration; `docker compose --project-name buildbarn --file <bb_root>/config/docker-compose.yml down` stops them.

## Not yet

- No TLS and no authentication: only for servers in a private network.
- The hard-linking build directory. The FUSE build directory of the reference deployment is faster, but needs
  privileged containers.
- No `bb-portal` (the web interface; it needs PostgreSQL).
