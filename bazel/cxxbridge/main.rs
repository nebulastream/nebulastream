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

//! Generates the C++ side of a cxx bridge, as cxxbridge-cmd does: cxxbridge <bridge.rs> <header out> <source out>.
//! The source includes the header (as the include path given), so that it sees the declarations the header pulls in.

use std::{env, fs, process};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 5 {
        eprintln!(
            "usage: {} <bridge.rs> <header out> <source out> <header include path>",
            args[0]
        );
        process::exit(2);
    }
    let source = fs::read_to_string(&args[1])
        .unwrap_or_else(|e| fail(&format!("cannot read {}: {e}", args[1])));
    let tokens: proc_macro2::TokenStream = source
        .parse()
        .unwrap_or_else(|e| fail(&format!("cannot parse {}: {e:?}", args[1])));
    let generated = cxx_gen::generate_header_and_cc(tokens, &cxx_gen::Opt::default())
        .unwrap_or_else(|e| fail(&format!("{}: {e}", args[1])));
    fs::write(&args[2], generated.header)
        .unwrap_or_else(|e| fail(&format!("cannot write {}: {e}", args[2])));
    let mut implementation = format!("#include <{}>\n", args[4]).into_bytes();
    implementation.extend(generated.implementation);
    fs::write(&args[3], implementation)
        .unwrap_or_else(|e| fail(&format!("cannot write {}: {e}", args[3])));
}

fn fail(message: &str) -> ! {
    eprintln!("cxxbridge: {message}");
    process::exit(1);
}
