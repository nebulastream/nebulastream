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

set -euo pipefail

readonly version='v1.31.0'
install_dir="${BAZELISK_INSTALL_DIR:-/usr/local/bin}"

case "$(uname -m)" in
    x86_64|amd64)
        artifact='bazelisk-linux-amd64'
        checksum='37c6c243a5a0d2cb6a16a74012c108c47ae9eb5c0455251881e66e7f393a4ce1'
        ;;
    aarch64|arm64)
        artifact='bazelisk-linux-arm64'
        checksum='202bd85dfd6b427187ffa0cf4892dbae7796ddd37a66f69c75519260492c4aaf'
        ;;
    *)
        echo "Unsupported Bazelisk architecture: $(uname -m)" >&2
        exit 1
        ;;
esac

staging_dir="$(mktemp -d)"
trap 'rm -rf -- "$staging_dir"' EXIT

curl --fail --show-error --location --retry 5 --retry-all-errors \
    "https://github.com/bazelbuild/bazelisk/releases/download/${version}/${artifact}" \
    -o "$staging_dir/bazelisk"
printf '%s  %s\n' "$checksum" "$staging_dir/bazelisk" | sha256sum --check --status

mkdir -p -- "$install_dir"
install -m 0755 "$staging_dir/bazelisk" "$install_dir/bazel"
ln -sf "$install_dir/bazel" "$install_dir/bazelisk"
echo "Installed Bazelisk ${version} at $install_dir/bazel"
