/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

// madsim's facade of tokio (Cargo.toml: madsim-tokio): tokio itself, or madsim's simulation under --cfg madsim. Named
// tokio here, as a rename in Cargo.toml would: a dependency called tokio would collide with the real tokio of other
// workspace crates in Bazel's crate_universe.
extern crate madsim_tokio as tokio;

use sea_orm_migration::prelude::*;

#[tokio::main]
async fn main() {
    cli::run_cli(migration::Migrator).await;
}
