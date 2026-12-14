#!/bin/sh
# Runs inside the CI container. Imitates a test step that starts helpers without labels
# (container, named and anonymous volume, network) and writes into the workspace.
set -eu

tag="leak-${GITHUB_RUN_ID}"
docker network create "${tag}-net"
docker volume create "${tag}-named"
docker run -d --name "${tag}-child" --network "${tag}-net" \
    -v "${tag}-named:/named" -v /anonymous \
    "${TEST_IMAGE}" sleep infinity

echo "Leaking helpers started, writing to ${WORKSPACE}/build/leaked-writer.txt"
# Like a build that keeps running: it creates build/ again when a later job removes it.
while true; do
    mkdir -p "${WORKSPACE}/build" && date >> "${WORKSPACE}/build/leaked-writer.txt" || true
    sleep 1
done
