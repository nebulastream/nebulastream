#!/usr/bin/env bash
# Checks that the job uses the runner's own rootless Docker daemon.
# The runner sets DOCKER_HOST in its .env file. Writes the socket path to GITHUB_ENV.
set -euo pipefail

: "${DOCKER_HOST:?the runner must set DOCKER_HOST in its .env file}"
sock="${DOCKER_HOST#unix://}"
[ -S "${sock}" ] || { echo "::error::No socket at ${sock}"; exit 1; }

options="$(docker info --format '{{json .SecurityOptions}}')"
docker info --format 'Runner daemon: Docker {{.ServerVersion}}, storage driver {{.Driver}}, cgroup {{.CgroupVersion}}, root {{.DockerRootDir}}'
echo "Security options: ${options}"
case "${options}" in
    *name=rootless*) ;;
    *) echo "::error::The daemon at ${DOCKER_HOST} is not rootless"; exit 1 ;;
esac

echo "NES_CI_DOCKER_SOCK=${sock}" >> "${GITHUB_ENV}"
