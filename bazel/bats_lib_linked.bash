# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The bats library of the Docker suites (scripts/testing/distributed_bats_lib.bash, NES_BATS_REAL_LIB) with images
# without the binaries (bazel/bats.bzl, link_binaries): a suite's images are otherwise the runtime image with a copy of
# a binary of some 500 MB, which docker build writes and compresses in every run, about 30 s per image.
#
# Here an image has a launcher at /usr/bin/<binary> instead, which runs .nes-bin/<binary> from the container's working
# directory or a directory above it (with the caller's argv[0]), and nes_distributed_start links the binaries into .nes-bin of the test's
# directory, which the suite's containers mount and work in.

source "$NES_BATS_REAL_LIB"

# The binaries of the images, "<container name>=<path>" separated by newlines: exported, as bats runs setup_file and the
# tests in different processes.
export NES_LINKED_BINARIES="${NES_LINKED_BINARIES:-}"

nes_linked_image() {
    local image_var="$1" prefix="$2" bin_path="$3" container_bin="$4" entrypoint="$5"
    local image_tag="${prefix}-$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')"
    local ctx
    ctx=$(mktemp -d)
    cat > "$ctx/$container_bin" <<LAUNCHER
#!/bin/bash
# argv[0] the name of the binary, as the callers start it through PATH without the launcher (tests match command
# lines, e.g. pkill -f "^nes-repl"); \$0 is the launcher's path.
directory=\$PWD
while :; do
    if [ -x "\$directory/.nes-bin/$container_bin" ]; then
        exec -a "\${0##*/}" "\$directory/.nes-bin/$container_bin" "\$@"
    fi
    [ "\$directory" = / ] && break
    directory=\$(dirname "\$directory")
done
echo "$container_bin: no .nes-bin/$container_bin in \$PWD or above (bazel/bats_lib_linked.bash)" >&2
exit 127
LAUNCHER
    chmod 755 "$ctx/$container_bin"
    printf 'FROM %s\nCOPY %s /usr/bin/\n%s\n' "$NES_RUNTIME_BASE_IMAGE" "$container_bin" "$entrypoint" \
        | docker build -q --pull=false --network=none --load -t "$image_tag" -f - "$ctx" > /dev/null
    rm -rf "$ctx"
    NES_LINKED_BINARIES+="$container_bin=$(realpath "$bin_path")"$'\n'
    export "$image_var=$image_tag"
}

nes_build_runtime_image() { nes_linked_image "$1" "$2" "$3" "$4" "ENTRYPOINT [\"$4\"]"; }
nes_build_app_image() { nes_linked_image "$1" "$2" "$3" "$4" ""; }

# No cleanup of other runs' resources by prefix: the shards of a suite, and other suites, run at the same time with the
# same local Docker daemon, and would delete each other's images. Each test removes its own (teardown).
nes_cleanup_leaked_resources() { :; }

eval "nes_real_$(declare -f nes_distributed_start)"
nes_distributed_start() {
    mkdir -p "$TEST_DIR/.nes-bin"
    local name path
    while IFS='=' read -r name path; do
        [ -n "$name" ] || continue
        # A hard link where the file system allows it, else a copy (about a second).
        ln -f "$path" "$TEST_DIR/.nes-bin/$name" 2> /dev/null || cp "$path" "$TEST_DIR/.nes-bin/$name"
    done <<< "$NES_LINKED_BINARIES"
    chmod -R a+rX "$TEST_DIR/.nes-bin"
    nes_real_nes_distributed_start
}
