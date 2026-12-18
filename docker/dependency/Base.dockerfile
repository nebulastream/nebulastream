# syntax=docker/dockerfile:1
# The Base Dockerfile installs and configures all relevant tooling to build the dependencies and NebulaStream.
# Currently our compiler toolchain is based on llvm-22 using libc++.
# Additionally we install a recent CMake version and the mold linker.
FROM ubuntu:26.04

ARG LLVM_TOOLCHAIN_VERSION=22
ARG MOLD_VERSION=2.41.0
ARG CMAKE_VERSION=4.3.3-0kitware1ubuntu26.04.1
ENV LLVM_TOOLCHAIN_VERSION=${LLVM_TOOLCHAIN_VERSION}

# One interruption of the Ubuntu archive fails every image build that runs at that moment.
# apt retries a failed download 10 times instead of 3, waiting from 1 s up to 30 s, which covers about 3 minutes instead of 7 s.
# The images built from this one keep the setting.
RUN echo 'Acquire::Retries "10";' > /etc/apt/apt.conf.d/80-retries

RUN apt update -y && apt install \
    wget \
    zip \
    unzip \
    tar \
    curl \
    gpg \
    git \
    ca-certificates \
    linux-libc-dev \
    build-essential \
    g++-15 \
    make \
    libssl-dev \
    openssl \
    python3 \
    python3-pip \
    python3-venv \
    ccache \
    ninja-build \
    pkg-config \
    -y \
    && apt clean && rm -rf /var/lib/apt/lists/*

# install llvm based toolchain
RUN curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key | gpg --dearmor -o /etc/apt/keyrings/llvm-snapshot.gpg \
    && chmod a+r /etc/apt/keyrings/llvm-snapshot.gpg \
    && echo "deb [arch="$(dpkg --print-architecture)" signed-by=/etc/apt/keyrings/llvm-snapshot.gpg] http://apt.llvm.org/"$(. /etc/os-release && echo "$VERSION_CODENAME")"/ llvm-toolchain-"$(. /etc/os-release && echo "$VERSION_CODENAME")"-${LLVM_TOOLCHAIN_VERSION} main" > /etc/apt/sources.list.d/llvm-snapshot.list \
    && echo "deb-src [arch="$(dpkg --print-architecture)" signed-by=/etc/apt/keyrings/llvm-snapshot.gpg] http://apt.llvm.org/"$(. /etc/os-release && echo "$VERSION_CODENAME")"/ llvm-toolchain-"$(. /etc/os-release && echo "$VERSION_CODENAME")"-${LLVM_TOOLCHAIN_VERSION} main" >> /etc/apt/sources.list.d/llvm-snapshot.list \
    && apt update -y && apt install clang-${LLVM_TOOLCHAIN_VERSION} llvm-${LLVM_TOOLCHAIN_VERSION} libc++-${LLVM_TOOLCHAIN_VERSION}-dev libc++abi-${LLVM_TOOLCHAIN_VERSION}-dev libclang-rt-${LLVM_TOOLCHAIN_VERSION}-dev -y \
    && apt clean && rm -rf /var/lib/apt/lists/*

# install recent version of the mold linker
# GitHub sometimes rejects the download link of a release asset (HTTP 618, `jwt:expired`), and a retry gets a new link.
# wget and plain `--retry` do not retry an unknown status, so this needs curl's `--retry-all-errors`.
RUN curl -fsSLO --retry 5 --retry-all-errors https://github.com/rui314/mold/releases/download/v${MOLD_VERSION}/mold-${MOLD_VERSION}-$(uname -m)-linux.tar.gz \
    && tar -xf mold-${MOLD_VERSION}-$(uname -m)-linux.tar.gz \
    && cp -r mold-${MOLD_VERSION}-$(uname -m)-linux/* /usr \
    && rm -rf mold-${MOLD_VERSION}-$(uname -m)-linux mold-${MOLD_VERSION}-$(uname -m)-linux.tar.gz \
    && mold --version

# install cmake from kitware apt repository
RUN curl -fsSL https://apt.kitware.com/keys/kitware-archive-latest.asc | gpg --dearmor -o /etc/apt/keyrings/kitware-archive-keyring.gpg \
    && chmod a+r /etc/apt/keyrings/kitware-archive-keyring.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/kitware-archive-keyring.gpg] https://apt.kitware.com/ubuntu/ $(. /etc/os-release && echo "$VERSION_CODENAME") main" > /etc/apt/sources.list.d/kitware.list \
    && apt update -y \
    && apt install cmake=${CMAKE_VERSION} cmake-data=${CMAKE_VERSION} -y \
    && cmake --version \
    && apt clean && rm -rf /var/lib/apt/lists/*

# default cmake generator is ninja
ENV CMAKE_GENERATOR=Ninja

# set default compiler to clang and make libc++ available via ldconfig
RUN ln -sf /usr/bin/clang-${LLVM_TOOLCHAIN_VERSION} /usr/bin/cc \
    && ln -sf /usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION} /usr/bin/c++ \
    && update-alternatives --install /usr/bin/cc cc /usr/bin/clang-${LLVM_TOOLCHAIN_VERSION} 30\
    && update-alternatives --install /usr/bin/c++ c++ /usr/bin/clang++-${LLVM_TOOLCHAIN_VERSION} 30\
    && update-alternatives --auto cc \
    && update-alternatives --auto c++ \
    && update-alternatives --display cc \
    && update-alternatives --display c++ \
    && echo /usr/lib/llvm-${LLVM_TOOLCHAIN_VERSION}/lib > /etc/ld.so.conf.d/libcxx.conf \
    && ldconfig \
    && ls -l /usr/bin/cc /usr/bin/c++ \
    && cc --version \
    && c++ --version
