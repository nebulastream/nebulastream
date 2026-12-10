# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Sourced by bazel/run_bats.sh and bazel/run_systest.sh: under --config=record (bazel/undo/record.sh), nes_record_wrap
# <variable> <binary> prints a shim that runs the binary under live-record, else the binary itself. Not for the Docker
# suites: their binaries run in containers, which have no live-record.

nes_record_selected() {
    local variable="$1" name="$2" entry
    [ -z "${NES_RECORD:-}" ] && return 0
    for entry in ${NES_RECORD//,/ }; do
        if [ "$entry" = "$variable" ] || [ "$entry" = "$name" ]; then
            return 0
        fi
    done
    return 1
}

nes_record_wrap() {
    local variable="$1" binary="$2" name shim
    name=$(basename "$binary")
    if [ -z "${NES_RECORD_LIVE_RECORD:-}" ] || [ -n "${NES_RUNTIME_BASE_IMAGE:-}" ] \
        || ! nes_record_selected "$variable" "$name"; then
        echo "$binary"
        return
    fi
    shim="$TEST_TMPDIR/nes-record/$name"
    mkdir -p "$(dirname "$shim")"
    cat > "$shim" <<SHIM
#!/bin/sh
exec "$NES_RECORD_LIVE_RECORD" --quiet --save-on "${NES_RECORD_SAVE_ON:-error}" -o "$NES_RECORD_DIR/$name-\$\$.undo" "$binary" "\$@"
SHIM
    chmod +x "$shim"
    echo "$shim"
}
