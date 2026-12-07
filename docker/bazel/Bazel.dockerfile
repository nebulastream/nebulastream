# syntax=docker/dockerfile:1
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The Bazel build of NebulaStream in a container (.devcontainer): Ubuntu with bazelisk, Bazel of .bazelversion and the
# tools of the build. Bazel fetches the external dependencies that a build needs when it needs them; with
# --config=remote, the actions run on Buildbarn.
#
#   docker build -f docker/bazel/Bazel.dockerfile -t nebulastream/nes-bazel .
#   docker run --rm -it -v "$PWD:/workspace" -w /workspace nebulastream/nes-bazel bazel build //...
#
# linux/amd64, as Buildbarn's workers; on a Mac, Docker runs it with Rosetta.
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd

# The tools that the build calls on the host besides Bazel's own: git (bazel/workspace_status.sh), patch
# (bazel/git_archive.bzl), xz (bazel/llvm_distribution.bzl: tar -J). socat and ssh for the devcontainer's connection to
# Buildbarn (.devcontainer).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git patch xz-utils socat openssh-client sudo less \
    && rm -rf /var/lib/apt/lists/*

ARG BAZELISK_VERSION=v1.31.0
RUN arch=$(dpkg --print-architecture) \
    && case "$arch" in \
        amd64) sha256=37c6c243a5a0d2cb6a16a74012c108c47ae9eb5c0455251881e66e7f393a4ce1 ;; \
        arm64) sha256=202bd85dfd6b427187ffa0cf4892dbae7796ddd37a66f69c75519260492c4aaf ;; \
       esac \
    && curl -fsSL -o /usr/local/bin/bazel \
        "https://github.com/bazelbuild/bazelisk/releases/download/${BAZELISK_VERSION}/bazelisk-linux-${arch}" \
    && echo "${sha256}  /usr/local/bin/bazel" | sha256sum -c \
    && chmod +x /usr/local/bin/bazel

# A user (rules_python's hermetic Python does not run as root), uid 1000 as the devcontainer's.
RUN userdel -r ubuntu 2>/dev/null || true \
    && useradd --create-home --uid 1000 --shell /bin/bash nes \
    && echo "nes ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/nes \
    && mkdir -p /opt/bazelisk \
    && chown nes:nes /opt/bazelisk
ENV BAZELISK_HOME=/opt/bazelisk

# Local actions execute on the platform of Buildbarn's workers (//bazel/platforms): its properties and name are part of
# the actions' keys and output paths, so local builds share cache entries with remote ones. The image's system has the
# workers' tools (Ubuntu 26.04).
RUN echo "build --extra_execution_platforms=//bazel/platforms:remote_linux_x86_64" > /etc/bazel.bazelrc

USER nes
# Bazel itself, the version of .bazelversion.
COPY --chown=nes:nes .bazelversion /tmp/bazelversion/.bazelversion
RUN cd /tmp/bazelversion && bazel version > /dev/null && rm -rf /tmp/bazelversion
# The mount point of the devcontainer's output base volume: Docker copies the owner into a new volume.
RUN mkdir -p /home/nes/.cache/bazel
WORKDIR /home/nes
