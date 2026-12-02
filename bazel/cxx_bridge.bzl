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

def cxx_bridge(name, src, include_dir, deps = [], **kwargs):
    """The C++ side of the bridge in `src`; its header is included as <include_dir/NAME.h> (NAME: src without .rs).

    Args:
        name: the cc_library.
        src: the Rust file with the #[cxx::bridge] module.
        include_dir: the directory of the header in includes, e.g. nes-logger-bindings.
        deps: what the bridge's C++ side needs (its include!(...) headers).
        **kwargs: passed to the cc_library.
    """
    stem = src.split("/")[-1].removesuffix(".rs")
    header = include_dir + "/" + stem + ".h"
    source = name + "_" + stem + ".cc"
    native.genrule(
        name = name + "_gen",
        srcs = [src],
        outs = [header, source],
        cmd = "$(execpath //bazel/cxxbridge) $< $(location {h}) $(location {s}) {h}".format(h = header, s = source),
        tools = ["//bazel/cxxbridge"],
    )
    cc_library(
        name = name,
        srcs = [source],
        hdrs = [header],
        # The header as <include_dir/NAME.h>: include_dir is a directory of this package.
        includes = ["."],
        deps = deps + ["@cxx_header"],
        **kwargs
    )
