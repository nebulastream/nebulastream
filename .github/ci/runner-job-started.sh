#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Job-started hook for self-hosted runners with their own rootless Docker daemon.
# The runner runs it before each job, also before the checkout (ACTIONS_RUNNER_HOOK_JOB_STARTED).
# When a job is cancelled, the runner stops only the docker client. Its containers keep running
# and can write into the workspace of the next job. This hook removes all containers, networks and
# volumes in the runner's daemon. It keeps images and volumes with the label nes-ci-persist.
# Containers that run as a user other than root write files that belong to a subordinate UID.
# The runner user cannot delete these files, and the checkout fails. The hook gives them back to the runner user.
# See docs/development/ci_runners.md.
set -euo pipefail

: "${DOCKER_HOST:?DOCKER_HOST must point to the rootless Docker daemon of this runner}"
if ! docker info --format '{{json .SecurityOptions}}' | grep -q 'name=rootless'; then
    echo "Refusing to clean ${DOCKER_HOST}: it is not a rootless Docker daemon" >&2
    exit 1
fi

docker ps -aq | xargs -r docker rm -f
docker volume prune --all --force --filter 'label!=nes-ci-persist'
docker network prune --force

# Workflows mount the large test data by volume name. Create the volume with the label, so that the cleanup keeps it.
if ! docker volume inspect test-file-cache >/dev/null 2>&1; then
    docker volume create --label nes-ci-persist test-file-cache
fi

# The work directory holds the workspaces of all repositories of this runner (<work>/<repo>/<repo>).
# Without GITHUB_WORKSPACE, the hook expects the default work directory next to itself in the runner directory.
if [ -n "${GITHUB_WORKSPACE:-}" ]; then
    work_dir="${GITHUB_WORKSPACE%/*/*}"
else
    work_dir="$(dirname "$(readlink -f "$0")")/_work"
fi
if [ -d "${work_dir}" ]; then
    # Root in a rootless container is the runner user on the host, and it may change the owner of all mapped UIDs.
    docker run --rm --network none -u 0:0 -v "${work_dir}:${work_dir}" alpine:3.24.4 \
        find "${work_dir}" -xdev \( ! -user 0 -o ! -group 0 \) -exec chown -h 0:0 {} +
fi
