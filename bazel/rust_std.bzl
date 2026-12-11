# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Rust's standard library, built from source with a sanitizer: what CMake does with cargo -Zbuild-std
(cmake/EnableRust.cmake). Under TSan, the synchronization inside a prebuilt std is invisible to the sanitizer, and
instrumented crates on top of it report races that do not exist.

One action runs cargo -Zbuild-std on an empty crate, offline: rust-src (@rust_src) brings std's sources and its
vendored dependencies. Its build scripts link with the C++ toolchain (clang, mold, the sysroot)."""

load("@rules_cc//cc:find_cc_toolchain.bzl", "find_cc_toolchain", "use_cc_toolchain")

# The crates of the prebuilt std (lib/rustlib/x86_64-unknown-linux-gnu/lib), without profiler_builtins (coverage only).
STD_CRATES = [
    "addr2line",
    "adler2",
    "alloc",
    "cfg_if",
    "compiler_builtins",
    "core",
    "getopts",
    "gimli",
    "hashbrown",
    "libc",
    "memchr",
    "miniz_oxide",
    "object",
    "panic_abort",
    "panic_unwind",
    "proc_macro",
    "rustc_demangle",
    "rustc_literal_escaper",
    "rustc_std_workspace_alloc",
    "rustc_std_workspace_core",
    "rustc_std_workspace_std",
    "std",
    "std_detect",
    "test",
    "unwind",
]

_SCRIPT = """
set -euo pipefail
root=$(pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# The linker of the build scripts (they run on the host): the C++ toolchain, as its own links (MODULE.bazel).
cat > "$work/cc" <<EOF
#!/bin/sh
exec "$root/{compiler}" --sysroot="$root/{sysroot}" -fuse-ld=mold -B"$root/{mold}" \\
    -rtlib=compiler-rt -unwindlib=libunwind -L"$root/{unwind}" "\\$@"
EOF
chmod +x "$work/cc"

mkdir -p "$work/crate/src" "$work/home"
cat > "$work/crate/Cargo.toml" <<EOF
[package]
name = "std_build"
version = "0.0.0"
edition = "2024"

[lib]
path = "src/lib.rs"
EOF
: > "$work/crate/src/lib.rs"

# std's dependencies from rust-src's vendor directory, as Rust's own bootstrap builds it.
cat > "$work/home/config.toml" <<EOF
[source.crates-io]
replace-with = "vendored-sources"

[source.vendored-sources]
directory = "$root/{library}/vendor"
EOF
export CARGO_HOME="$work/home"
export RUSTC="$root/{rustc}"
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER="$work/cc"
export __CARGO_TESTS_ONLY_SRC_ROOT="$root/{library}"
# Only the target's crates (std) get the flags, not the build scripts: cargo applies RUSTFLAGS to the --target build.
export RUSTFLAGS="{rustflags}"
export CARGO_PROFILE_RELEASE_DEBUG=line-tables-only
export CARGO_INCREMENTAL=0
(cd "$work/crate" && "$root/{cargo}" build --quiet --offline --release \\
    --target x86_64-unknown-linux-gnu \\
    -Zbuild-std=std,panic_abort,panic_unwind,proc_macro,test \\
    --target-dir "$work/target")

# The target's crates, wherever cargo's layout puts them (deps/, or build/<package>/<hash>/out/ in newer versions).
release="$work/target/x86_64-unknown-linux-gnu/release"
for crate in {crates}; do
    found=$(find "$release" -name "lib$crate-*.rlib")
    if [ "$(echo "$found" | grep -c .)" != 1 ]; then
        echo "expected one lib$crate-*.rlib in the std build, found: $found" >&2
        find "$work/target" -name '*.rlib' | head -40 >&2
        exit 1
    fi
    cp "$found" "$root/{out_dir}/lib$crate.rlib"
    # Newer cargo versions keep the full metadata in a .rmeta next to the .rlib (which then holds a stub only).
    if [ -f "${{found%.rlib}}.rmeta" ]; then
        cp "${{found%.rlib}}.rmeta" "$root/{out_dir}/lib$crate.rmeta"
    else
        echo "no metadata for $crate: ${{found%.rlib}}.rmeta" >&2
        exit 1
    fi
done
"""

def _rust_std_impl(ctx):
    cc_toolchain = find_cc_toolchain(ctx)
    outputs = [
        ctx.actions.declare_file("{}/lib{}.{}".format(ctx.label.name, crate, extension))
        for crate in STD_CRATES
        for extension in ["rlib", "rmeta"]
    ]
    library = [f for f in ctx.files.rust_src if f.path.endswith("/library/Cargo.lock")]
    if len(library) != 1:
        fail("rust_src must contain library/Cargo.lock")
    ctx.actions.run_shell(
        outputs = outputs,
        inputs = depset(
            [ctx.file._unwind, ctx.file._mold],
            transitive = [
                depset(ctx.files.rust_src),
                depset(ctx.files.rustc_files),
                depset(ctx.files.host_std),
                depset(ctx.files.rust_lld),
                ctx.attr.rust_lld[DefaultInfo].default_runfiles.files,
                cc_toolchain.all_files,
            ],
        ),
        tools = [ctx.executable.cargo, ctx.executable.rustc],
        command = _SCRIPT.format(
            cargo = ctx.executable.cargo.path,
            compiler = cc_toolchain.compiler_executable,
            crates = " ".join(STD_CRATES),
            library = library[0].dirname,
            mold = ctx.file._mold.dirname,
            out_dir = outputs[0].dirname,
            rustc = ctx.executable.rustc.path,
            rustflags = " ".join(ctx.attr.rustflags),
            sysroot = cc_toolchain.sysroot,
            unwind = ctx.file._unwind.dirname,
        ),
        mnemonic = "RustStd",
        # PATH for the toolchain's cc_wrapper.sh (realpath, ...).
        use_default_shell_env = True,
        progress_message = "Building Rust's standard library from source (%{label})",
    )
    return [DefaultInfo(files = depset(outputs))]

rust_std = rule(
    implementation = _rust_std_impl,
    doc = "Rust's standard library from source, with the given rustc flags (see the file's documentation).",
    attrs = {
        "cargo": attr.label(mandatory = True, executable = True, cfg = "exec", allow_single_file = True),
        # The prebuilt std of the rustc that runs the build scripts.
        "host_std": attr.label(mandatory = True, cfg = "exec"),
        # rustc's self-contained linker (gcc-ld), which current nightlies ask for; the cc wrapper's mold wins.
        "rust_lld": attr.label(mandatory = True, cfg = "exec"),
        "rust_src": attr.label(mandatory = True),
        "rustc": attr.label(mandatory = True, executable = True, cfg = "exec", allow_single_file = True),
        # rustc's shared libraries (librustc_driver).
        "rustc_files": attr.label(mandatory = True, cfg = "exec"),
        "rustflags": attr.string_list(),
        "_mold": attr.label(default = "@mold//:bin/mold", allow_single_file = True),
        "_unwind": attr.label(default = "@llvm_distribution//:lib/x86_64-unknown-linux-gnu/libunwind.a", allow_single_file = True),
    },
    toolchains = use_cc_toolchain(),
)

def _std_without_profiler_impl(ctx):
    # Links in this package: rules_rust's rust_stdlib_filegroup derives files next to them.
    outputs = []
    for f in ctx.files.srcs:
        if f.basename.endswith((".rlib", ".rmeta", ".so", ".a")) and "profiler_builtins" not in f.basename:
            link = ctx.actions.declare_file("%s/%s" % (ctx.label.name, f.basename))
            ctx.actions.symlink(output = link, target_file = f)
            outputs.append(link)
    return [DefaultInfo(files = depset(outputs))]

std_without_profiler = rule(
    implementation = _std_without_profiler_impl,
    doc = "A prebuilt standard library without profiler_builtins (Rust's copy of LLVM's profile runtime): bazel/rust.",
    attrs = {"srcs": attr.label_list(allow_files = True)},
)
