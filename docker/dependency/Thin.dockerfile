# Thin development image: includes the full toolchain and dev tools but does NOT
# build vcpkg dependencies during image creation.  Dependencies are built at
# container runtime via CMake manifest mode and cached in Docker volumes.
#
# Build:  docker build -f docker/dependency/Thin.dockerfile -t nes-dev-thin .
# Run:    docker run -v $(pwd):/nebulastream -w /nebulastream -it nes-dev-thin bash

# ---------------------------------------------------------------------------
# Stage 1: Download and extract prebuilt MLIR/Clang for all sanitizer variants
# ---------------------------------------------------------------------------
FROM alpine:latest AS llvm-download
ARG LLVM_VERSION=22-clang22-v2
RUN apk update && apk add zstd curl
RUN ARCH=$(uname -m) && \
    if [ "$ARCH" = "aarch64" ]; then ARCH_NAME=arm64; \
    elif [ "$ARCH" = "x86_64" ]; then ARCH_NAME=x64; \
    else echo "Unsupported architecture: $ARCH" && exit 1; fi && \
    for SANITIZER in none address thread undefined; do \
        curl -fSL "https://github.com/nebulastream/clang-binaries/releases/download/vmlir-${LLVM_VERSION}/nes-llvm-${LLVM_VERSION}-${ARCH_NAME}-${SANITIZER}-libcxx.tar.zstd" -o llvm.tar.zstd && \
        zstd --decompress llvm.tar.zstd --stdout | tar -x && \
        mv clang clang-${SANITIZER}-libcxx; \
        if [ "$ARCH_NAME" = "x64" ]; then \
            curl -fSL "https://github.com/nebulastream/clang-binaries/releases/download/vmlir-${LLVM_VERSION}/nes-llvm-${LLVM_VERSION}-${ARCH_NAME}-${SANITIZER}-libstdcxx.tar.zstd" -o llvm.tar.zstd && \
            zstd --decompress llvm.tar.zstd --stdout | tar -x && \
            mv clang clang-${SANITIZER}-local; \
        else \
            mkdir -p clang-${SANITIZER}-local; \
        fi; \
    done

# ---------------------------------------------------------------------------
# Stage 2: Final thin image
# ---------------------------------------------------------------------------
FROM node:22-bookworm-slim AS node-runtime

FROM nebulastream/nes-development-base:latest
ARG ANTLR4_VERSION=4.13.2
ARG TARGETARCH
ENV NES_ARCH=${TARGETARCH}

# Remove the unused default login user from the noble base image.
RUN userdel -r ubuntu 2>/dev/null || true

# -- Install AWS CLI (for R2 binary cache) ----------------------------------
RUN ARCH=$(uname -m) && \
    if [ "$ARCH" = "x86_64" ]; then \
        URL="https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip"; \
    elif [ "$ARCH" = "aarch64" ]; then \
        URL="https://awscli.amazonaws.com/awscli-exe-linux-aarch64.zip"; \
    else \
        echo "Unsupported architecture: $ARCH" && exit 1; \
    fi && \
    curl "$URL" -o "awscliv2.zip" && \
    unzip -q awscliv2.zip && \
    ./aws/install -i /usr/local/aws-cli -b /usr/local/bin && \
    rm -rf awscliv2.zip aws

# -- Install oh-my-pi coding agent (prebuilt binary) -------------------------
ARG OMP_VERSION=18.8.9
RUN curl -fsSL https://omp.sh/install | PI_INSTALL_DIR=/usr/local/bin sh -s -- --binary --ref v${OMP_VERSION} && \
    omp --version

# -- Install Codex and Pi coding agents ------------------------------------
COPY --from=node-runtime /usr/local/ /usr/local/
ARG CODEX_VERSION=0.163.0
ARG PI_VERSION=1.11.0
RUN npm install -g --ignore-scripts \
        @openai/codex@${CODEX_VERSION} \
        @earendil-works/pi-coding-agent@${PI_VERSION} && \
    npm cache clean --force && \
    codex --version && \
    pi --version

# -- Install Antigravity terminal coding agent (native agy CLI) -------------
COPY .devcontainer/install-antigravity.sh /usr/local/share/nes/install-antigravity.sh
RUN bash /usr/local/share/nes/install-antigravity.sh

# -- Install dev tools (merged from Development.dockerfile) -----------------
RUN apt-get update -y && apt-get install -y \
        clang-format-${LLVM_TOOLCHAIN_VERSION} \
        clang-tidy-${LLVM_TOOLCHAIN_VERSION} \
        lldb-${LLVM_TOOLCHAIN_VERSION} \
        gdb \
        vim \
        python3-venv \
        python3-bs4 \
        openjdk-21-jre-headless \
        bats \
        expect \
        jq \
        yq \
    && rm -rf /var/lib/apt/lists/*

ENV EDITOR=vim

# -- Install the stable and nightly Rust toolchain ----------------------------
ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PATH=/usr/local/cargo/bin:$PATH \
    RUST_VERSION=1.90.0

RUN set -eux; \
    \
    arch="$(dpkg --print-architecture)"; \
    case "$arch" in \
        'amd64') \
            rustArch='x86_64-unknown-linux-gnu'; \
            rustupSha256='20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c'; \
            ;; \
        'arm64') \
            rustArch='aarch64-unknown-linux-gnu'; \
            rustupSha256='e3853c5a252fca15252d07cb23a1bdd9377a8c6f3efa01531109281ae47f841c'; \
            ;; \
        *) \
            echo >&2 "unsupported architecture: $arch"; \
            exit 1; \
            ;; \
    esac; \
    \
    url="https://static.rust-lang.org/rustup/archive/1.28.2/${rustArch}/rustup-init"; \
    wget --progress=dot:giga "$url"; \
    echo "${rustupSha256} *rustup-init" | sha256sum -c -; \
    \
    chmod +x rustup-init; \
    ./rustup-init -y --no-modify-path --profile minimal --default-toolchain ${RUST_VERSION} --default-host ${rustArch}; \
    rm rustup-init; \
    chmod -R a+w $RUSTUP_HOME $CARGO_HOME; \
    \
    rustup install nightly; \
    rustup component add rustfmt; \
    rustup component add rustfmt rust-src --toolchain nightly; \
    rustup --version; \
    cargo --version; \
    rustc --version;

# Install IREE compiler tools for ML inference (ONNX → IREE compilation)
ARG IREE_COMPILER_VERSION=3.11.0
RUN python3 -m venv /opt/iree && \
    /opt/iree/bin/pip install --no-cache-dir \
        iree-base-compiler==${IREE_COMPILER_VERSION} \
        iree-turbine \
        onnx && \
    ln -s /opt/iree/bin/iree-compile /usr/local/bin/iree-compile && \
    ln -s /opt/iree/bin/iree-import-onnx /usr/local/bin/iree-import-onnx && \
    iree-compile --version

# Antlr JAR (required by the antlr4 vcpkg port)
RUN curl -fSL "https://www.antlr.org/download/antlr-${ANTLR4_VERSION}-complete.jar" \
        -o /opt/antlr-${ANTLR4_VERSION}-complete.jar \
    && echo "eae2dfa119a64327444672aff63e9ec35a20180dc5b8090b7a6ab85125df4d76  /opt/antlr-${ANTLR4_VERSION}-complete.jar" \
       | sha256sum -c \
    && chmod 744 /opt/antlr-${ANTLR4_VERSION}-complete.jar

# ClangBuildAnalyzer
RUN git clone https://github.com/aras-p/ClangBuildAnalyzer.git \
    && cmake -B ClangBuildAnalyzer/build -S ClangBuildAnalyzer -DCMAKE_INSTALL_PREFIX=/usr \
    && cmake --build ClangBuildAnalyzer/build -j \
    && cmake --install ClangBuildAnalyzer/build \
    && rm -rf ClangBuildAnalyzer \
    && ClangBuildAnalyzer --version

# GDB Libc++ Pretty Printer
RUN wget -P /usr/share/libcxx/ https://raw.githubusercontent.com/llvm/llvm-project/refs/tags/llvmorg-19.1.7/libcxx/utils/gdb/libcxx/printers.py && \
    cat <<EOF > /etc/gdb/gdbinit
    python
    import sys
    sys.path.insert(0, '/usr/share/libcxx')
    import printers
    printers.register_libcxx_printer_loader()
    end
EOF

# -- Copy prebuilt LLVM variants from download stage ------------------------
COPY --from=llvm-download /clang-none-libcxx      /clang-none-libcxx
COPY --from=llvm-download /clang-address-libcxx   /clang-address-libcxx
COPY --from=llvm-download /clang-thread-libcxx    /clang-thread-libcxx
COPY --from=llvm-download /clang-undefined-libcxx /clang-undefined-libcxx
COPY --from=llvm-download /clang-none-local       /clang-none-local
COPY --from=llvm-download /clang-address-local    /clang-address-local
COPY --from=llvm-download /clang-thread-local     /clang-thread-local
COPY --from=llvm-download /clang-undefined-local  /clang-undefined-local

# -- Copy vcpkg manifest and ports (NOT built) ------------------------------
ADD vcpkg /vcpkg_input
ENV VCPKG_FORCE_SYSTEM_BINARIES=1

# -- Bootstrap vcpkg (just the binary, not dependencies) --------------------
# Check out the clone at the manifest's builtin-baseline so the helper
# scripts, the bootstrapped vcpkg tool, and the port recipes all come from
# the same era.  An unpinned HEAD drifts ahead of the baseline and can
# require newer system tools than the base image ships (e.g. scripts using
# CMake features the installed cmake does not have) and invalidates every
# binary-cache entry on each image rebuild.
RUN cd /vcpkg_input \
    && git clone https://github.com/microsoft/vcpkg.git vcpkg_repository \
    && git -C vcpkg_repository checkout "$(jq -r '."builtin-baseline"' vcpkg.json)" \
    && vcpkg_repository/bootstrap-vcpkg.sh --disableMetrics \
    && chmod -R a+rwX /vcpkg_input

# -- Create volume mount points with correct permissions --------------------
RUN mkdir -p /vcpkg-binary-cache /ccache /test-file-cache \
    && chmod 777 /vcpkg-binary-cache /ccache /test-file-cache

# -- Environment: CMake will use manifest mode via VCPKG_ROOT ---------------
ENV VCPKG_ROOT=/vcpkg_input/vcpkg_repository

# -- Entrypoint: configures R2 binary cache at runtime ----------------------
COPY docker/dependency/nes-thin-entrypoint.sh /usr/local/bin/nes-thin-entrypoint.sh
RUN chmod +x /usr/local/bin/nes-thin-entrypoint.sh
ENTRYPOINT ["/usr/local/bin/nes-thin-entrypoint.sh"]
CMD ["bash"]

# Container root maps to the host user when using rootless Docker.
# Keep feature installation aligned with the devcontainer runtime user.
ARG USERNAME=root
USER root

# cloud-40 RAM bootstrap/checkpoints require these even on a fresh image.
RUN apt-get update && apt-get install -y --no-install-recommends python3 rsync \
    && rm -rf /var/lib/apt/lists/*

# Install uv and pre-populate the repository Python workspace venv (matches Development.dockerfile).
COPY --from=ghcr.io/astral-sh/uv:0.9.5 /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock /tmp/nes-python/
RUN set -eux; \
    cd /tmp/nes-python; \
    UV_PROJECT_ENVIRONMENT=/opt/nes/python-venv UV_PYTHON_DOWNLOADS=never uv sync --frozen --all-packages --no-cache --python /usr/bin/python3; \
    /opt/nes/python-venv/bin/python -m compileall -q /opt/nes/python-venv/lib; \
    chmod -R a+rX /opt/nes/python-venv; \
    rm -rf /tmp/nes-python
ENV UV_PROJECT_ENVIRONMENT=/opt/nes/python-venv

# Bundle the untracked CMakeUserPresets.json template and installer so presets
# remain available even after switching to branches without .devcontainer/.
COPY .devcontainer/CMakeUserPresets.template.json /usr/local/share/nes/CMakeUserPresets.json
COPY .devcontainer/setup-cmake-presets.sh /usr/local/bin/nes-setup-cmake-presets.sh
RUN chmod +x /usr/local/bin/nes-setup-cmake-presets.sh

# -- Bazel (Bazelisk) + Buildbarn SSH tunnel tooling -------------------------
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client iproute2 \
    && rm -rf /var/lib/apt/lists/*
COPY .devcontainer/install-bazel.sh /usr/local/share/nes/install-bazel.sh
RUN bash /usr/local/share/nes/install-bazel.sh
ENV BAZELISK_HOME=/tmp/bazelisk

COPY .devcontainer/buildbarn_known_hosts /etc/ssh/nes_buildbarn_known_hosts
RUN chmod 644 /etc/ssh/nes_buildbarn_known_hosts
COPY .agents/skills/nes-bazel /usr/local/share/nes/skills/nes-bazel
COPY .agents/skills/nes-build /usr/local/share/nes/skills/nes-build
COPY .devcontainer/bazel-tunnel.sh /usr/local/bin/nes-bazel-tunnel
COPY .devcontainer/clwb-project-views /usr/local/share/nes/clwb-project-views
COPY .devcontainer/clwb-run-configs /usr/local/share/nes/clwb-run-configs
COPY .devcontainer/setup-bazel.sh /usr/local/bin/nes-setup-bazel.sh
RUN chmod +x /usr/local/bin/nes-bazel-tunnel /usr/local/bin/nes-setup-bazel.sh \
        /usr/local/share/nes/skills/nes-bazel/scripts/overlay.sh \
        /usr/local/share/nes/skills/nes-bazel/scripts/generated_block.py \
    && ln -sf /usr/local/share/nes/skills/nes-bazel/scripts/overlay.sh /usr/local/bin/nes-bazel-overlay


