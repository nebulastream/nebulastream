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

# The Bazel build of NebulaStream in a container. Three images from one file:
#
# - dev (the default target, .devcontainer/devcontainer.json): Ubuntu with bazelisk and the tools of the build. Bazel
#   fetches the external dependencies that a build needs when it needs them.
#   docker build -f docker/bazel/Bazel.dockerfile -t nebulastream/nes-bazel .
#   docker run --rm -it -v "$PWD:/workspace" -w /workspace nebulastream/nes-bazel bazel build //...
#
# - vendor (target "vendor"): only /opt/nebulastream/vendor, every external dependency of //... and of the images, for
#   every build type (x86_64, --config=arm64, the sanitizers), vendored from the checkout that the image is built from.
#   FROM scratch: no system, it changes only with the dependencies.
#   docker build -f docker/bazel/Bazel.dockerfile --target vendor -t nebulastream/nes-bazel-vendor:<tag> .
#
# - dev-offline (target "dev-offline", .devcontainer/offline/devcontainer.json): dev with the vendor directory, from
#   this build's vendor stage or from a vendor image (VENDOR_IMAGE). A checkout with the same dependencies builds
#   without network; with newer ones, Bazel fetches what changed.
#   docker build -f docker/bazel/Bazel.dockerfile --target dev-offline \
#       --build-arg VENDOR_IMAGE=nebulastream/nes-bazel-vendor:<tag> -t nebulastream/nes-bazel:offline .
#
# Only for linux/amd64: some vendored repositories are results of the host's tools (bazel/runtimes.bzl compiles with the
# x86_64 toolchain). On a Mac, Docker runs the images with Rosetta.

# The vendor directory of the dev image: this file's vendor stage, or a vendor image.
ARG VENDOR_IMAGE=vendor

# --- Ubuntu with bazelisk and the tools of the build ---------------------------------------------------------------
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd AS tools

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
    && mkdir -p /opt/bazelisk /opt/nebulastream \
    && chown nes:nes /opt/bazelisk /opt/nebulastream
ENV BAZELISK_HOME=/opt/bazelisk
USER nes
# Bazel itself, the version of .bazelversion.
COPY --chown=nes:nes .bazelversion /tmp/bazelversion/.bazelversion
RUN cd /tmp/bazelversion && bazel version > /dev/null && rm -rf /tmp/bazelversion

# --- The vendored repositories -------------------------------------------------------------------------------------
FROM tools AS vendoring
# One directory for every build type: the configurations differ in compiler flags, not in repositories, except for
# those vendored here (aarch64's sysroot and runtimes, the Rust std sources of the sanitizers). The image targets are
# manual: //... leaves them out. The repository cache (a cache mount) only speeds up rebuilds of the image; the checkout
# and Bazel's output base are not part of it.
COPY --chown=nes:nes . /tmp/nebulastream
RUN --mount=type=cache,target=/home/nes/.cache/bazel-repository,uid=1000,gid=1000 \
    cd /tmp/nebulastream \
    && for config in "" --config=arm64 --config=asan --config=tsan --config=ubsan; do \
        bazel --output_user_root=/tmp/bazel-root vendor $config \
            --repository_cache=/home/nes/.cache/bazel-repository --vendor_dir=/opt/nebulastream/vendor \
            //... //docker:nes-single-node-worker_amd64_tarball //docker:nes-single-node-worker_arm64_tarball \
        || exit 1; \
       done \
    && bazel --output_user_root=/tmp/bazel-root shutdown \
    && rm -rf /tmp/bazel-root /tmp/nebulastream

FROM scratch AS vendor
COPY --from=vendoring /opt/nebulastream/vendor /opt/nebulastream/vendor

# --- The dev images ------------------------------------------------------------------------------------------------
FROM tools AS dev-base
# The mount point of the devcontainer's output base volume: Docker copies the owner into a new volume.
RUN mkdir -p /home/nes/.cache/bazel
WORKDIR /home/nes

FROM ${VENDOR_IMAGE} AS vendor_source

FROM dev-base AS dev-offline
COPY --from=vendor_source --chown=nes:nes /opt/nebulastream/vendor /opt/nebulastream/vendor
USER root
# Every Bazel command takes the vendored repositories (the system bazelrc).
RUN echo "common --vendor_dir=/opt/nebulastream/vendor" > /etc/bazel.bazelrc
USER nes

# The default target: without vendored repositories.
FROM dev-base AS dev
