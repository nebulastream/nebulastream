# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""madsim's facade crates under the names that the coordinator's sources use. crate_universe sees them under their
package names (bazel/cargo_workspace.bzl); Cargo.toml names them tokio, tonic and tonic-build."""

MADSIM_ALIASES = {
    "@crates//:madsim-tokio": "tokio",
    "@crates//:madsim-tonic": "tonic",
    "@crates//:madsim-tonic-build": "tonic_build",
}

def madsim_aliases(aliases):
    """The aliases of a coordinator target (aliases() of @crates) with madsim's facades under their Cargo.toml names."""
    return aliases | MADSIM_ALIASES
