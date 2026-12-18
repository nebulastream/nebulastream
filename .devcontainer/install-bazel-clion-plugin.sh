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

# Install Bazel for CLion (com.google.idea.bazel.clwb) into the CLion backend plugins directory.
plugins_dir="${NES_CLION_PLUGINS_DIR:-${HOME}/.local/share/JetBrains/CLion${NES_CLION_VERSION:-2026.3}}"
version="2026.10.30.0"
archive="clion-2026.3-${version}.zip"
checksum="6dd24a3f231c429099be4333e6bc9694b23c1ce142d05ce2d782bbfcde24230b"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

curl --fail --location --silent --show-error --retry 3 \
    "https://downloads.marketplace.jetbrains.com/files/9554/1207726/${archive}" \
    --output "$tmp_dir/plugin.zip"
printf '%s  %s\n' "$checksum" "$tmp_dir/plugin.zip" | sha256sum --check --status
unzip -q "$tmp_dir/plugin.zip" -d "$tmp_dir/extracted"

mkdir -p "$plugins_dir"
rm -rf "$plugins_dir/clwb"
cp -a "$tmp_dir/extracted/clwb" "$plugins_dir/"
echo "Installed Bazel for CLion ${version} in $plugins_dir/clwb"
