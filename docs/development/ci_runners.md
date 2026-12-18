# Self-Hosted CI Runners

All self-hosted jobs run on runners with the label `rootless`. Each of these runners runs as an unprivileged user and
has its own rootless Docker daemon. This has two effects:

- A job cannot get root on the machine through the Docker socket. Root in a container is the runner user on the host.
- Runners do not share containers, volumes or networks. A hook removes what earlier jobs left in the runner's daemon
  before each job starts.
- Containers that run as a user other than root (for example the `nes-runtime-base` image of the Docker tests) write
  files that belong to a subordinate UID. The runner user cannot delete them. The hook gives these files back to the
  runner user before the checkout.

Before this change, all runners used the root Docker daemon of the machine. When a job was cancelled, the runner
stopped only the `docker` client. The container kept running in the workspace, and it wrote into the build directory
of the next job on the same runner.

## Labels

Self-hosted jobs ask for the label `rootless` instead of `Build`. A rootless runner has the labels of the runner it
replaces, with `rootless` in place of `Build`. For example, a runner on an x64 machine with much memory has
`self-hosted`, `Linux`, `X64`, `rootless`, `dep-builder` and `large-memory`. Do not give a rootless runner the label
`Build`, and do not give a runner with the root Docker daemon the label `rootless`. Then no job runs on the wrong kind
of runner. Jobs that ask for a label which no rootless runner has stay in the queue.

## Set up a runner

The steps below are for Ubuntu 24.04 with Docker from the docker.com apt repository. Use one user per runner, so that
each runner has its own daemon. The examples use the user `github-ci-runner` and the directory
`/data-2/github-runners/<runner name>`.

### As root

1. Install the packages:
   ```bash
   apt-get install -y uidmap dbus-user-session passt docker-ce-rootless-extras
   ```
2. Create the user. Do not add it to the group `docker` and do not give it sudo, because either one gives it root.
   ```bash
   useradd --create-home --shell /bin/bash github-ci-runner
   grep github-ci-runner /etc/subuid /etc/subgid   # each file must show a range of 65536 IDs
   loginctl enable-linger github-ci-runner
   mkdir -p /data-2/github-runners/<runner name> && chown github-ci-runner: /data-2/github-runners/<runner name>
   ```
3. Ubuntu 24.04 blocks user namespaces for unprivileged users. Allow them for `rootlesskit`:
   ```bash
   cat > /etc/apparmor.d/usr.bin.rootlesskit <<'EOF'
   abi <abi/4.0>,
   include <tunables/global>
   /usr/bin/rootlesskit flags=(unconfined) {
     userns,
     include if exists <local/usr.bin.rootlesskit>
   }
   EOF
   systemctl restart apparmor.service
   ```
4. Delegate the cgroup controllers, so that `--memory` and `--cpus` work in rootless containers:
   ```bash
   mkdir -p /etc/systemd/system/user@.service.d
   printf '[Service]\nDelegate=cpu cpuset io memory pids\n' > /etc/systemd/system/user@.service.d/delegate.conf
   systemctl daemon-reload
   ```

### As the runner user

Open the shell with `sudo machinectl shell github-ci-runner@`. With `su` or `sudo -u`, the systemd user session is
missing and the setup tool fails.

1. Install the rootless daemon. Keep its data on the large disk, and use `pasta` for the network, because the default
   `slirp4netns` is slow:
   ```bash
   mkdir -p ~/.config/docker
   echo '{"data-root": "/data-2/github-runners/<runner name>/docker"}' > ~/.config/docker/daemon.json
   dockerd-rootless-setuptool.sh install
   mkdir -p ~/.config/systemd/user/docker.service.d
   printf '[Service]\nEnvironment=DOCKERD_ROOTLESS_ROOTLESSKIT_NET=pasta\nEnvironment=DOCKERD_ROOTLESS_ROOTLESSKIT_PORT_DRIVER=implicit\n' \
     > ~/.config/systemd/user/docker.service.d/net.conf
   systemctl --user daemon-reload && systemctl --user restart docker
   ```
2. Check the daemon. The security options must contain `name=rootless`:
   ```bash
   export DOCKER_HOST=unix:///run/user/$(id -u)/docker.sock
   docker info --format '{{.SecurityOptions}} {{.Driver}} {{.CgroupVersion}}'
   docker run --rm --memory 64m alpine:3.24.4 echo ok
   ```
3. Log in to Docker Hub with the CI account: `docker login`.
4. Install the runner from the "New runner" page of the organization into `/data-2/github-runners/<runner name>/runner`.
   Give it the labels from [Labels](#labels).
5. Copy `.github/ci/runner-job-started.sh` from this repository to the runner directory. Then add these lines to the
   file `.env` in the runner directory:
   ```bash
   DOCKER_HOST=unix:///run/user/<uid of github-ci-runner>/docker.sock
   ACTIONS_RUNNER_HOOK_JOB_STARTED=/data-2/github-runners/<runner name>/runner/runner-job-started.sh
   ```

### As root, after the runner setup

Install and start the runner service for the runner user:
```bash
cd /data-2/github-runners/<runner name>/runner && ./svc.sh install github-ci-runner && ./svc.sh start
```

## Effects on workflows

- `run-in-container` mounts the socket from `DOCKER_HOST` and runs the container as root. A container that runs as
  the image's user (`1001` in the CI image) maps to a subordinate UID and cannot write the workspace.
- Job containers (`container:` in a workflow) use `--user root` for the same reason.
- The runner user has no sudo. Steps that need sudo run only on GitHub-hosted runners.
- `--network host` is the network namespace of the rootless daemon, not the network of the machine.
