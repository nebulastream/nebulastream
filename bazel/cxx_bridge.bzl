# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""cxx bridges between Rust and C++ (add_cxx_bridge in CMake): the generated C++ code as a cc_library."""

load("@rules_cc//cc:cc_library.bzl", "cc_library")

def cxx_bridge(name, include_dir, src = None, srcs = [], deps = [], **kwargs):
    """The C++ side of the bridges in `srcs` (or `src`), in one cc_library: the header of NAME.rs is included as
    <include_dir/NAME.h>, as add_cxx_bridge's FILES. One library, as the bridges of a crate may include each other's
    headers.

    Args:
        name: the cc_library.
        include_dir: the directory of the headers in includes, e.g. nes-logger-bindings.
        src: the Rust file with the #[cxx::bridge] module (a single one).
        srcs: the Rust files with #[cxx::bridge] modules.
        deps: what the bridges' C++ side needs (their include!(...) headers).
        **kwargs: passed to the cc_library.
    """
    headers, sources = [], []
    for rust in ([src] if src else []) + srcs:
        stem = rust.split("/")[-1].removesuffix(".rs")
        header = include_dir + "/" + stem + ".h"
        source = name + "_" + stem + ".cc"
        native.genrule(
            name = name + "_gen_" + stem,
            srcs = [rust],
            outs = [header, source],
            cmd = "$(execpath //bazel/cxxbridge) $< $(location {h}) $(location {s}) {h}".format(h = header, s = source),
            tools = ["//bazel/cxxbridge"],
        )
        headers.append(header)
        sources.append(source)
    cc_library(
        name = name,
        srcs = sources,
        hdrs = headers,
        # The headers as <include_dir/NAME.h>: include_dir is a directory of this package.
        includes = ["."],
        # //bazel:defines: as every NebulaStream target (the build settings, and the CPU of the benchmark build).
        deps = deps + ["@cxx_header", "//bazel:defines"],
        **kwargs
    )
