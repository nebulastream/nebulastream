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

# Sets up the untracked Bazel overlay, Buildbarn user.bazelrc, CLion .bazelproject,
# and user-level nes-bazel/nes-build agent skills so they persist across branch switches.
#
# Usage: setup-bazel.sh [--force] [target-dir]
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

force=0
if [[ "${1:-}" == "--force" ]]; then
    force=1
    shift
fi

target="${1:-$(git rev-parse --show-toplevel 2>/dev/null || pwd)}"
target="$(cd "$target" && pwd)"

# 1. Install user-level agent skills so nes-bazel & nes-build stay discoverable
#    even when switching the workspace to branches without .agents/skills/.
skills_src=""
if [[ -d "$target/.agents/skills/nes-bazel" ]]; then
    skills_src="$target/.agents/skills"
elif [[ -d "/usr/local/share/nes/skills" ]]; then
    skills_src="/usr/local/share/nes/skills"
fi

if [[ -n "$skills_src" ]]; then
    for skill in nes-bazel nes-build; do
        if [[ -d "$skills_src/$skill" ]]; then
            for dest_root in "${PI_CODING_AGENT_DIR:-$HOME/.pi/agent}/skills" "$HOME/.claude/skills"; do
                mkdir -p "$dest_root/$skill"
                cp -a "$skills_src/$skill/." "$dest_root/$skill/"
            done
        fi
    done
fi

# 2. Install the untracked Bazel overlay (origin/ls/bazel-main) if not already installed.
overlay_cmd=""
if [[ -x "/usr/local/bin/nes-bazel-overlay" ]]; then
    overlay_cmd="/usr/local/bin/nes-bazel-overlay"
elif [[ -x "$target/.agents/skills/nes-bazel/scripts/overlay.sh" ]]; then
    overlay_cmd="$target/.agents/skills/nes-bazel/scripts/overlay.sh"
fi

if git -C "$target" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    overlay_state="$(git -C "$target" rev-parse --path-format=absolute --git-path nes-bazel-overlay)"
    if [[ ! -f "$overlay_state/ref" && -n "$overlay_cmd" ]]; then
        echo "Installing NebulaStream Bazel overlay in $target..."
        (cd "$target" && "$overlay_cmd" install) || echo "warning: Bazel overlay install deferred (run 'nes-bazel-overlay install' manually)" >&2
    fi
fi

# 3. Write untracked user.bazelrc for Buildbarn over the local/container SSH tunnel.
#    Uses /tmp/bazel for output_user_root so output bases sit on RAM tmpfs on cloud-40.
user_bazelrc="$target/user.bazelrc"
if [[ ! -f "$user_bazelrc" || $force -eq 1 ]]; then
    cat > "$user_bazelrc" <<'EOF'
# Managed by nes-setup-bazel.sh (untracked).
# Buildbarn remote execution over SSH tunnel on 127.0.0.1:8980.
startup --digest_function=BLAKE3
startup --output_user_root=/tmp/bazel

build:remote --remote_executor=grpc://127.0.0.1:8980
build:remote-cache --remote_cache=grpc://127.0.0.1:8980
build:remote --disk_cache=
build --experimental_disk_cache_gc_max_size=50G
EOF
    echo "Wrote $user_bazelrc"
fi

# 4. Write untracked .bazelproject so CLion's Bazel plugin (clwb) syncs, builds,
#    and tests remotely on Buildbarn (--config=remote) instead of locally.
bazelproject="$target/.bazelproject"
if [[ ! -f "$bazelproject" || $force -eq 1 ]]; then
    cat > "$bazelproject" <<'EOF'
directories:
  .
  -cmake-build-*
  -.devcontainer

derive_targets_from_directories: true

build_flags:
  --config=remote

sync_flags:
  --config=remote

test_flags:
  --config=remote
EOF
    echo "Wrote $bazelproject"
fi

# 5. Ensure untracked local files stay hidden in .git/info/exclude across branch switches.
if exclude="$(git -C "$target" rev-parse --path-format=absolute --git-path info/exclude 2>/dev/null)"; then
    mkdir -p "$(dirname "$exclude")"
    touch "$exclude"
    for entry in "CMakeUserPresets.json" "user.bazelrc" ".bazelproject" ".clwb/"; do
        if ! grep -qxF "$entry" "$exclude"; then
            echo "$entry" >> "$exclude"
        fi
    done
fi
