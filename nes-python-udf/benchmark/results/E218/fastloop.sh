#!/bin/bash
# Copies the changed files of the Codon fork checkout into the vcpkg buildtree of the installed codon-compiler port,
# rebuilds libcodonc, swaps it into the NES build's vcpkg_installed tree and rebuilds the UDF runner.
# Usage: fastloop.sh FORK_CHECKOUT NES_CHECKOUT
set -euo pipefail
FORK=$1; NES=$2
T=$NES/../nes-toolchain/vcpkg/buildtrees/codon-compiler
I=$NES/cmake-build-relwithdebinfo-libstdcxx-none/vcpkg_installed/x64-linux-none-local
S=$(grep CMAKE_HOME_DIRECTORY "$T/x64-linux-none-local-rel/CMakeCache.txt" | cut -d= -f2)
(cd "$FORK" && git status --short | awk '{print $2}') | while read -r f; do cp "$FORK/$f" "$S/$f"; done
(cd "$T/x64-linux-none-local-rel" && LLVM_TOOLCHAIN_VERSION=22 ninja codonc > /dev/null)
cp "$T/x64-linux-none-local-rel/libcodonc.a" "$I/lib/libcodonc.a.new" && mv -f "$I/lib/libcodonc.a.new" "$I/lib/libcodonc.a"
for h in codon/parser/cache.h codon/parser/visitors/typecheck/typecheck.h; do
    cp "$S/$h" "$I/include/$h.new" && mv -f "$I/include/$h.new" "$I/include/$h"
done
(cd "$NES" && cmake --build --preset nes-relwithdebinfo-libstdcxx-none --target nes-python-udf-runner 2>&1 | grep -E "error|FAILED" | head -20) || true
