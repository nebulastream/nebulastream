#!/usr/bin/env bash
# Removes everything that earlier jobs left in the runner's own Docker daemon:
# all containers, all networks, and all volumes without the label nes-ci-persist.
# Images stay. Only use this on a daemon that belongs to one runner.
set -euo pipefail

: "${DOCKER_HOST:?DOCKER_HOST must point to the runner daemon}"
case "${DOCKER_HOST}" in
    unix:///var/run/docker.sock | unix:///run/docker.sock)
        echo "::error::Refusing to clean the shared host daemon (${DOCKER_HOST})"
        exit 1
        ;;
esac

docker ps -aq | xargs -r docker rm -f
docker volume prune --all --force --filter 'label!=nes-ci-persist'
docker network prune --force
