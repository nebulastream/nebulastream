# syntax=docker/dockerfile:1
# Development image for the Pong video demo (demo/pong): a regular development image plus the vcpkg packages that the
# Video source (ffmpeg: avcodec, avformat, swscale) and the Image function plugin (OpenCV: core, imgproc) link.
#
# The packages are built with the same vcpkg baseline, overlay triplets and overlay ports as the dependency image, then
# merged into its prebuilt tree at /vcpkg/installed. This avoids rebuilding the whole dependency image for two
# packages; a dependency image built from vcpkg/vcpkg.json (features "video" and "image") contains the same files.
#
# Build context: the repository root.
#   docker build -f docker/pong/DevelopmentPong.dockerfile \
#     --build-arg DEV_IMAGE=nebulastream/nes-development:<tag> --build-arg ARCH=arm64 \
#     -t nes-pong-development:local .
# Packages that are already in the prebuilt tree (zlib, ...) keep their files when the new ones are merged in.
ARG DEV_IMAGE
FROM ${DEV_IMAGE}
ARG ARCH
ARG VCPKG_CACHE_PUBLIC_URL="https://pub-5953001ad2a543df8a2121726cf1908b.r2.dev"
USER root
SHELL ["/bin/bash", "-c"]
COPY vcpkg/vcpkg.json vcpkg/print-build-failure-logs.sh /vcpkg_pong/
COPY vcpkg/custom-triplets /vcpkg_pong/custom-triplets
COPY vcpkg/vcpkg-registry /vcpkg_pong/vcpkg-registry
ENV VCPKG_FORCE_SYSTEM_BINARIES=1
# On x64, the ffmpeg port assembles ffmpeg's SIMD code with nasm. The development image has no nasm, and
# VCPKG_FORCE_SYSTEM_BINARIES keeps vcpkg from downloading one. The arm64 build does not use nasm.
RUN if [ "${ARCH}" = x64 ]; then \
        apt-get update && apt-get install -y --no-install-recommends nasm && rm -rf /var/lib/apt/lists/*; \
    fi
RUN set -eo pipefail; \
    cd /vcpkg_pong; \
    triplet="${ARCH}-linux-${VCPKG_SANITIZER}-${VCPKG_STDLIB}"; \
    host_triplet="${ARCH}-linux-none-${VCPKG_STDLIB}"; \
    baseline=$(grep -o '"builtin-baseline": "[0-9a-f]*"' vcpkg.json | cut -d'"' -f4); \
    git clone -q https://github.com/microsoft/vcpkg.git vcpkg_repository; \
    git -C vcpkg_repository checkout -q "$baseline"; \
    ./vcpkg_repository/bootstrap-vcpkg.sh -disableMetrics; \
    export VCPKG_BINARY_SOURCES="clear;http,${VCPKG_CACHE_PUBLIC_URL}/{sha}.zip,read"; \
    ./vcpkg_repository/vcpkg install --classic \
        --x-install-root=/vcpkg_pong/installed \
        --overlay-triplets=custom-triplets --overlay-ports=vcpkg-registry/ports \
        --triplet="$triplet" --host-triplet="$host_triplet" \
        "ffmpeg[core,avcodec,avformat,swscale]" "opencv4[core]" 2>&1 | tee /tmp/vcpkg-install.log \
      || { bash ./print-build-failure-logs.sh /tmp/vcpkg-install.log ./vcpkg_repository/buildtrees || true; exit 1; }; \
    cp -rn "installed/$triplet/." "/vcpkg/installed/$triplet/"; \
    for list in installed/vcpkg/info/*.list; do \
        [ -e "/vcpkg/installed/vcpkg/info/$(basename "$list")" ] || cp "$list" /vcpkg/installed/vcpkg/info/; \
    done; \
    chmod -R g=u,o=u /vcpkg/installed; \
    cd /; rm -rf /vcpkg_pong /root/.cache/vcpkg; \
    ls /vcpkg/installed/$triplet/share | grep -iE 'ffmpeg|opencv'
