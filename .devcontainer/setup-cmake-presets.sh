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

# Installs the devcontainer CMakeUserPresets.json into a NebulaStream checkout
# (default: the git top-level of the current dir) and hides it from git via
# .git/info/exclude. Works for worktrees too: the exclude file lives in the
# common git dir, so it is shared by all worktrees and survives branch switches.
#
# Usage: setup-cmake-presets.sh [--force] [target-dir]
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
if [[ -f "$SCRIPT_DIR/CMakeUserPresets.template.json" ]]; then
    TEMPLATE="$SCRIPT_DIR/CMakeUserPresets.template.json"
elif [[ -f "/usr/local/share/nes/CMakeUserPresets.json" ]]; then
    TEMPLATE="/usr/local/share/nes/CMakeUserPresets.json"
else
    echo "error: CMakeUserPresets.template.json not found in $SCRIPT_DIR or /usr/local/share/nes" >&2
    exit 1
fi

force=0
if [[ "${1:-}" == "--force" ]]; then
    force=1
    shift
fi

target="${1:-$(git rev-parse --show-toplevel 2>/dev/null || pwd)}"
target="$(cd "$target" && pwd)"
dest="$target/CMakeUserPresets.json"

if [[ ! -f "$target/CMakeLists.txt" ]]; then
    echo "error: $target does not look like a CMake project root" >&2
    exit 1
fi

if [[ -f "$dest" && $force -eq 0 ]]; then
    if cmp -s "$TEMPLATE" "$dest"; then
        echo "CMakeUserPresets.json already up to date in $target"
    else
        echo "CMakeUserPresets.json exists in $target and differs from the template; keeping it (use --force to overwrite)"
    fi
else
    cp "$TEMPLATE" "$dest"
    echo "Copied CMakeUserPresets.json to $target"
fi

if exclude="$(git -C "$target" rev-parse --path-format=absolute --git-path info/exclude 2>/dev/null)"; then
    mkdir -p "$(dirname "$exclude")"
    touch "$exclude"
    if ! grep -qxF "CMakeUserPresets.json" "$exclude"; then
        echo "CMakeUserPresets.json" >> "$exclude"
        echo "Added CMakeUserPresets.json to $exclude"
    fi
else
    echo "warning: $target is not a git repository; skipped exclude" >&2
fi
