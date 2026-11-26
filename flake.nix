{
  description = "NebulaStream development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    flake-utils.url = "github:numtide/flake-utils";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    { nixpkgs, flake-utils, rust-overlay, ... }:
    flake-utils.lib.eachSystem [ "x86_64-linux" "aarch64-linux" ] (
      system:
      let
        pkgs = import nixpkgs {
          inherit system;
          overlays = [ (import rust-overlay) ];
        };
        lib = pkgs.lib;
        rustToolchain = pkgs.rust-bin.stable.latest.default;
        # The single place to change when upgrading the compiler toolchain or the prebuilt MLIR binaries.
        # The MLIR hashes in .nix/mlir/package.nix belong to mlirRelease.
        llvmToolchain = rec {
          llvmToolchainVersion = "22";
          llvmPackages = pkgs.${"llvmPackages_${llvmToolchainVersion}"};
          mlirVersion = "22";
          mlirBuild = "clang${llvmToolchainVersion}-v2";
          mlirRelease = "vmlir-${mlirVersion}-${mlirBuild}";
          mlirAssetPrefix = "nes-llvm-${mlirVersion}-${mlirBuild}";
        };
        llvm = llvmToolchain.llvmPackages;
        packageToolchainArgs = { inherit (llvmToolchain) llvmPackages; };
        inherit (llvmToolchain) llvmToolchainVersion;
        clangTidyDiffCommand = "clang-tidy-diff-${llvmToolchainVersion}.py";
        clangStdenv = llvm.stdenv;
        libcxxStdenv = llvm.libcxxStdenv;
        stdenvForStdlib = stdlib:
          if stdlib.name == "libcxx" then llvm.libcxxStdenv else clangStdenv;
        mkShellForStdlib = stdlib: pkgs.mkShell.override { stdenv = stdenvForStdlib stdlib; };

        sanitizerOptions = {
          none = {
            name = "none";
            cmakeValue = "none";
            envValue = "none";
            extraEnv = { };
            extraPackages = [ ];
            compilerFlags = [ ];
            linkerFlags = [ ];
          };
          address = {
            name = "asan";
            cmakeValue = "address";
            envValue = "address";
            extraEnv = {
              ASAN_OPTIONS = "detect_leaks=1";
            };
            extraPackages = [ llvm.compiler-rt llvm.compiler-rt.dev ];
            compilerFlags = [ "-fsanitize=address" "-fno-omit-frame-pointer" ];
            linkerFlags = [ "-fsanitize=address" ];
          };
          thread = {
            name = "tsan";
            cmakeValue = "thread";
            envValue = "thread";
            extraEnv = {
              TSAN_OPTIONS = "halt_on_error=1";
            };
            extraPackages = [ llvm.compiler-rt llvm.compiler-rt.dev ];
            compilerFlags = [ "-fsanitize=thread" ];
            linkerFlags = [ "-fsanitize=thread" ];
          };
          undefined = {
            name = "ubsan";
            cmakeValue = "undefined";
            envValue = "undefined";
            extraEnv = {
              UBSAN_OPTIONS = "print_stacktrace=1";
            };
            extraPackages = [ llvm.compiler-rt llvm.compiler-rt.dev ];
            compilerFlags = [ "-fsanitize=undefined" ];
            linkerFlags = [ "-fsanitize=undefined" ];
          };
        };

        sanitizerNames = builtins.attrNames sanitizerOptions;

        stdlibOptions = {
          libstdcxx = {
            name = "libstdcxx";
            cmakeValue = "OFF";
            envValue = "libstdcxx";
            extraEnv = { };
            extraPackages = [ pkgs.stdenv.cc.cc.lib ];
          };
          libcxx = {
            name = "libcxx";
            cmakeValue = "ON";
            envValue = "libcxx";
            extraEnv = { };
            extraPackages = [ llvm.libcxx pkgs.stdenv.cc.cc.lib ];
          };
        };

        stdlibNames = builtins.attrNames stdlibOptions;
        defaultStdlibName = "libstdcxx";

        antlr4Version = "4.13.2";
        simdjsonBasePkg =
          let
            version = "4.0.7";
          in
          pkgs.simdjson.overrideAttrs (_: {
            inherit version;
            src = pkgs.fetchFromGitHub {
              owner = "simdjson";
              repo = "simdjson";
              rev = "v${version}";
              hash = "sha256-8pmFtMpML7tTXbH1E3aIpSTQkNF8TFcIPOm2nwnKxkA=";
            };
          });

        packagesForStdlib = { stdlib, extraInputs ? [ ], sanitizer ? sanitizerOptions.none }:
          let
            useLibcxx = stdlib.name == "libcxx";
            overrideStdenv = pkg:
              if useLibcxx then pkg.override { stdenv = libcxxStdenv; }
              else pkg;
            fmtPkg = overrideStdenv pkgs.fmt_11;
            spdlogPkg = spdlogPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx fmtPkg;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            gflagsPkg = overrideStdenv pkgs.gflags;
            glogBase = pkgs.glog.override (
              {
                gflags = gflagsPkg;
                gtest = gtestPkg;
              }
              // lib.optionalAttrs useLibcxx { stdenv = libcxxStdenv; }
            );
            glogPkg =
              if useLibcxx then glogBase.overrideAttrs (old: old // { doCheck = false; })
              else glogBase;
            abseilPkg = abseilPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
              compilerFlags = sanitizer.compilerFlags;
            };
            protobufPkg = protobufPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
              abseil = abseilPkg;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            gtestPkg = overrideStdenv pkgs.gtest;
            rapidcheckPkg = (overrideStdenv pkgs.rapidcheck).overrideAttrs (old: {
              outputs = [ "out" ];
              buildInputs = lib.unique ((old.buildInputs or [ ]) ++ extraInputs);
            });
            re2Pkg = re2Packages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
              abseil = abseilPkg;
              gtest = gtestPkg;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            grpcPkg = grpcPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
              protobuf = protobufPkg;
              abseil = abseilPkg;
              re2 = re2Pkg;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            yamlPkg = overrideStdenv pkgs.yaml-cpp;
            replxxPkg = overrideStdenv pkgs.replxx;
            magicEnumPkg = magicEnumPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            boostPkg = overrideStdenv pkgs.boost;
            pugixmlPkg = overrideStdenv pkgs.pugixml;
            xbyakPkg = overrideStdenv xbyakBasePkg;
            simdjsonPkg = overrideStdenv simdjsonBasePkg;
            nlohmannJsonPkg = nlohmannJsonPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            reflectCppPkg = reflectCppPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            nameofPkg = nameofPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            scopeGuardPkg = scopeGuardPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            follyPkg = follyPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx fmtPkg;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            pahoMqttPkg = pahoMqttPackages.withSanitizer {
              extraPackages = extraInputs;
              inherit useLibcxx;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            openvinoPkg = openvinoPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit
                useLibcxx
                nlohmannJsonPkg
                pugixmlPkg
                xbyakPkg
                ;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            baseThirdPartyDeps =
              [
                fmtPkg
                spdlogPkg
                simdjsonPkg
                nlohmannJsonPkg
                grpcPkg
                protobufPkg
                abseilPkg
                yamlPkg
                replxxPkg
                magicEnumPkg
                boostPkg
                gflagsPkg
                glogPkg
                gtestPkg
                rapidcheckPkg
                pugixmlPkg
                xbyakPkg
                follyPkg
                re2Pkg
                reflectCppPkg
                nameofPkg
                scopeGuardPkg
                openvinoPkg
              ]
              ++ [
                pkgs.highs
                pkgs.openssl.dev
                pkgs.zstd.dev
                pkgs.zlib.dev
                pkgs.libdwarf.dev
                pkgs.libffi
                pkgs.libxml2
                pkgs.python3
                pkgs.openjdk21
                pkgs.howard-hinnant-date
                pkgs.libuuid
                pahoMqttPkg.c
                pahoMqttPkg.cpp
                pkgs.rdkafka
                # The Video source plugin (libavformat, libavcodec, libswscale).
                pkgs.ffmpeg-headless.dev
                pkgs.curl
                pkgs.c-ares
                pkgs.cyrus_sasl
              ];
          in {
            inherit fmtPkg spdlogPkg follyPkg baseThirdPartyDeps;
          };

        nlohmannJsonPackages = pkgs.callPackage ./.nix/nlohmann_json/package.nix packageToolchainArgs;
        abseilPackages = pkgs.callPackage ./.nix/abseil/package.nix (packageToolchainArgs // { abseil-cpp = pkgs.abseil-cpp_202608; });
        re2Packages = pkgs.callPackage ./.nix/re2/package.nix packageToolchainArgs;
        protobufPackages = pkgs.callPackage ./.nix/protobuf/package.nix packageToolchainArgs;
        grpcPackages = pkgs.callPackage ./.nix/grpc/package.nix packageToolchainArgs;
        # OpenVINO 2025.3.0 uses CPU feature flags that newer xbyak releases removed; this is the version vcpkg builds it with.
        xbyakBasePkg = pkgs.xbyak.overrideAttrs (old: rec {
          version = "7.28";
          src = pkgs.fetchFromGitHub {
            owner = "herumi";
            repo = "xbyak";
            rev = "v${version}";
            hash = "sha256-jBxpNeA2Ed13zpJ++ODsjKgSC14z/RTFX3px4SapeS0=";
          };
          # prefetch* takes a memory operand of any size (oneDNN writes prefetcht0(byte[...])); see the vcpkg port.
          patches = (old.patches or [ ]) ++ [ ./vcpkg/vcpkg-registry/ports/xbyak/prefetch-any-mem-size.patch ];
        });
        openvinoPackages = pkgs.callPackage ./.nix/openvino/package.nix (packageToolchainArgs // { xbyak = xbyakBasePkg; });

        ccacheFlags = [
          "-DCMAKE_C_COMPILER_LAUNCHER=ccache"
          "-DCMAKE_CXX_COMPILER_LAUNCHER=ccache"
        ];

        ccacheShellHook = ''
          export CCACHE_DIR="$PWD/.ccache"
          export CCACHE_BASEDIR="$PWD"
          mkdir -p "$CCACHE_DIR"
          export CMAKE_C_COMPILER_LAUNCHER=ccache
          export CMAKE_CXX_COMPILER_LAUNCHER=ccache
        '';

        antlr4Packages = pkgs.callPackage ./.nix/antlr4/package.nix packageToolchainArgs;
        cpptracePackages = pkgs.callPackage ./.nix/cpptrace/package.nix packageToolchainArgs;
        argparsePackages = pkgs.callPackage ./.nix/argparse/package.nix packageToolchainArgs;
        libcuckooPackages = pkgs.callPackage ./.nix/libcuckoo/package.nix packageToolchainArgs;
        magicEnumPackages = pkgs.callPackage ./.nix/magic_enum/package.nix packageToolchainArgs;
        reflectCppPackages = pkgs.callPackage ./.nix/reflect_cpp/package.nix packageToolchainArgs;
        nameofPackages = pkgs.callPackage ./.nix/nameof/package.nix packageToolchainArgs;
        scopeGuardPackages = pkgs.callPackage ./.nix/scope_guard/package.nix packageToolchainArgs;
        spdlogPackages = pkgs.callPackage ./.nix/spdlog/package.nix packageToolchainArgs;
        follyPackages = pkgs.callPackage ./.nix/folly/package.nix packageToolchainArgs;
        pahoMqttPackages = pkgs.callPackage ./.nix/paho_mqtt/package.nix packageToolchainArgs;

        mlirPackages = import ./.nix/mlir/package.nix {
          inherit pkgs;
          inherit (llvmToolchain) mlirVersion mlirRelease mlirAssetPrefix;
        };
        mlirBinaryFor = cfg: mlirPackages.forOptions cfg;

        # nautilus must see the same fmt and spdlog as NebulaStream, their headers are part of its interface.
        nautilusPackagesFor = { mlirBinary, packageSet }:
          import ./.nix/nautilus/package.nix {
            inherit pkgs mlirBinary;
            inherit (llvmToolchain) llvmPackages;
            inherit (packageSet) fmtPkg spdlogPkg;
          };

        sanitizerPackageSet = {
          antlr4 = antlr4Packages;
          cpptrace = cpptracePackages;
          argparse = argparsePackages;
          libcuckoo = libcuckooPackages;
          nlohmann_json = nlohmannJsonPackages;
        };

        sanitizerPackages = lib.attrValues sanitizerPackageSet;

        mkThirdPartyDeps = combo:
          let
            sanitizer = combo.sanitizer;
            stdlib = combo.stdlib;
            mlirBinary = combo.mlirBinary;
            extraInputs = sanitizer.extraPackages ++ stdlib.extraPackages;
            packageSet = packagesForStdlib {
              inherit stdlib extraInputs sanitizer;
            };
            baseThirdPartyDeps = packageSet.baseThirdPartyDeps;
            baseWithDev = lib.unique (baseThirdPartyDeps ++ map lib.getDev baseThirdPartyDeps);
            useLibcxx = stdlib.name == "libcxx";
            sanitizerArgs = {
              extraPackages = extraInputs;
              inherit useLibcxx;
              compilerFlags = sanitizer.compilerFlags;
              linkerFlags = sanitizer.linkerFlags;
            };
            sanitizedDeps = map (pkg: pkg.withSanitizer sanitizerArgs) sanitizerPackages;
            nautilusPackages = nautilusPackagesFor { inherit mlirBinary packageSet; };
            sanitizedNautilus = nautilusPackages.withSanitizer {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
          in
          baseWithDev
          ++ sanitizedDeps
          ++ [ sanitizedNautilus ];

        mkCmakeContext = combo:
          let
            sanitizer = combo.sanitizer;
            stdlib = combo.stdlib;
            mlirBinary = combo.mlirBinary;
            thirdPartyDeps = mkThirdPartyDeps combo;
            cmakeInputs = [ mlirBinary libdwarfModule ] ++ thirdPartyDeps;
            cmakePrefixPath = lib.makeSearchPath "" cmakeInputs;
            pkgConfigPath = lib.concatStringsSep ":" (
              map (dir: lib.makeSearchPath dir thirdPartyDeps) [
                "lib/pkgconfig"
                "share/pkgconfig"
              ]
            );
            includeRoots = lib.unique (map (dep: "${dep}/include") (thirdPartyDeps ++ sanitizer.extraPackages ++ stdlib.extraPackages ++ [ mlirBinary ]));
            includePath = lib.concatStringsSep ":" includeRoots;
            includePathCMake = lib.concatStringsSep ";" includeRoots;
            libraryRoots = lib.unique (map (dep: "${dep}/lib") (thirdPartyDeps ++ sanitizer.extraPackages ++ stdlib.extraPackages ++ [ mlirBinary ]));
            libraryPath = lib.concatStringsSep ":" libraryRoots;
            includeFlags = lib.concatStringsSep " " (map (path: "-isystem ${path}") includeRoots);
            libcxxLinkerFlags = lib.optionals (stdlib.name == "libcxx") [
              "-L${llvm.libcxx}/lib"
              "-L${pkgs.stdenv.cc.cc.lib}/lib"
              "-lc++abi"
              "-Wl,--no-as-needed"
              "-lstdc++"
              "-Wl,--as-needed"
            ];
            linkerFlags = lib.concatStringsSep " " libcxxLinkerFlags;
            baseEnv = rec {
              CMAKE_PREFIX_PATH = cmakePrefixPath;
              PKG_CONFIG_PATH = pkgConfigPath;
              MLIR_DIR = "${mlirBinary}/lib/cmake/mlir";
              LLVM_DIR = "${mlirBinary}/lib/cmake/llvm";
              CMAKE_MODULE_PATH = lib.makeSearchPath "share/cmake/Modules" [ libdwarfModule ];
              CPATH = includePath;
              CPLUS_INCLUDE_PATH = CPATH;
              C_INCLUDE_PATH = CPATH;
              LIBRARY_PATH = libraryPath;
              CMAKE_CXX_STANDARD_INCLUDE_DIRECTORIES = includePathCMake;
              # cargo links through `cc` by default, which is gcc here. gcc hands its options to collect2 in a
              # single environment variable, which exceeds the kernel's per-string limit with this many inputs.
              CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER = "clang";
              CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER = "clang";
            };
            extraEnv = lib.optionalAttrs (linkerFlags != "") {
              LDFLAGS = linkerFlags;
              CMAKE_EXE_LINKER_FLAGS = linkerFlags;
              CMAKE_SHARED_LINKER_FLAGS = linkerFlags;
              CMAKE_MODULE_LINKER_FLAGS = linkerFlags;
            };
            commonCmakeEnv = baseEnv // extraEnv;
          in {
            inherit thirdPartyDeps cmakeInputs cmakePrefixPath pkgConfigPath commonCmakeEnv;
          };

        cmakeCommonFlags = combo: [
          "-DUSE_LOCAL_MLIR=ON"
          "-DUSE_LIBCXX_IF_AVAILABLE=${combo.stdlib.cmakeValue}"
          "-DNES_USE_SYSTEM_DEPS=ON"
          "-DLLVM_TOOLCHAIN_VERSION=${llvmToolchainVersion}"
          "-DMLIR_DIR=${combo.mlirBinary}/lib/cmake/mlir"
          "-DLLVM_DIR=${combo.mlirBinary}/lib/cmake/llvm"
          "-DANTLR4_JAR_LOCATION=${antlr4Jar}"
          "-DCMAKE_MODULE_PATH=${libdwarfModule}/share/cmake/Modules"
          "-DUSE_SANITIZER=${combo.sanitizer.cmakeValue}"
        ];

        mkVariantAttrset = builder:
          let
            combos =
              lib.listToAttrs (
                lib.concatMap
                  (sanName:
                    let
                      sanitizer = sanitizerOptions.${sanName};
                    in
                    map (stdName:
                      let
                        stdlib = stdlibOptions.${stdName};
                        comboName = "${sanitizer.name}-${stdlib.name}";
                      in {
                        name = comboName;
                        value = builder {
                          sanitizerName = sanName;
                          stdlibName = stdName;
                          inherit sanitizer stdlib;
                        };
                      }
                    ) stdlibNames
                  )
                  sanitizerNames
              );
            addAliases =
              lib.foldl'
                (acc: sanName:
                  let
                    sanitizer = sanitizerOptions.${sanName};
                    defaultStdlib = stdlibOptions.${defaultStdlibName};
                    defaultKey = "${sanitizer.name}-${defaultStdlib.name}";
                    defaultValue = acc.${defaultKey};
                  in
                  acc
                  // { ${sanName} = defaultValue; }
                  // { ${sanitizer.name} = defaultValue; }
                )
                combos
                sanitizerNames;
          in addAliases;

        antlr4Jar = pkgs.fetchurl {
          url = "https://www.antlr.org/download/antlr-${antlr4Version}-complete.jar";
          hash = "sha256-6uLfoRmmQydERnKv9j6ew1ogGA3FuAkLemq4USXfTXY=";
        };

        devCmakePrelude = pkgs.writeText "nes-dev-prelude.cmake" ''
          find_package(gflags CONFIG REQUIRED)
          if (NOT TARGET gflags_shared AND TARGET gflags::gflags_shared)
            add_library(gflags_shared ALIAS gflags::gflags_shared)
          endif ()
          find_package(glog CONFIG REQUIRED)
          add_compile_definitions(GLOG_USE_GLOG_EXPORT=1)
        '';

        patchRoot = ./.nix;

        patchFilesFor = package:
          let
            packageDir = patchRoot + "/${package}/patches";
          in
          lib.optionals (builtins.pathExists packageDir) (
            let
              entries = builtins.readDir packageDir;
              patchNames = lib.filter (name: lib.strings.hasSuffix ".patch" name)
                (lib.attrNames (lib.filterAttrs (_: type: type == "regular") entries));
            in
            map (name: packageDir + "/${name}") patchNames
          );

        nebulastreamPatches = patchFilesFor "nebulastream";

        libdwarfModule = pkgs.writeTextFile {
          name = "libdwarf-cmake";
          destination = "/share/cmake/Modules/Findlibdwarf.cmake";
          text = ''
            set(libdwarf_INCLUDE_DIR "${pkgs.libdwarf.dev}/include/libdwarf-2")
            find_library(libdwarf_LIBRARY
              NAMES dwarf libdwarf
              PATHS
                "${(pkgs.libdwarf.lib or pkgs.libdwarf)}/lib"
                "${pkgs.libdwarf}/lib"
            )
            include(FindPackageHandleStandardArgs)
            find_package_handle_standard_args(libdwarf DEFAULT_MSG libdwarf_INCLUDE_DIR libdwarf_LIBRARY)
            if(libdwarf_FOUND)
              add_library(libdwarf::libdwarf UNKNOWN IMPORTED)
              set_target_properties(libdwarf::libdwarf PROPERTIES
                IMPORTED_LOCATION ''${libdwarf_LIBRARY}
                INTERFACE_INCLUDE_DIRECTORIES ''${libdwarf_INCLUDE_DIR})
              set(libdwarf_INCLUDE_DIRS ''${libdwarf_INCLUDE_DIR})
              set(LIBDWARF_INCLUDE_DIRS ''${libdwarf_INCLUDE_DIR})
              set(libdwarf_LIBRARIES libdwarf::libdwarf)
              set(LIBDWARF_LIBRARIES libdwarf::libdwarf)
            endif()
          '';
        };

        formatRunner = pkgs.writeShellApplication {
          name = "nes-format";
          runtimeInputs =
            [
              pkgs.git
              pkgs.coreutils
              pkgs.findutils
              pkgs.gnugrep
              pkgs.gawk
              pkgs.python3
              pkgs.rustfmt
              pkgs.util-linux
            ]
            ++ llvmTools;
          text = ''
            set -euo pipefail
            if [ ! -x ./scripts/format.sh ]; then
              echo "nes-format: run this command from the NebulaStream repository root" >&2
              exit 1
            fi
            if [ "$#" -gt 0 ]; then
              echo "nes-format: always runs with -i; ignoring extra arguments: $*" >&2
            fi
            ./scripts/format.sh -i
          '';
        };

        clangTidyDiffScript = "${llvm.clang-unwrapped.src}/clang-tools-extra/clang-tidy/tool/clang-tidy-diff.py";

        clangTidyDiffRunner = pkgs.writeShellApplication {
          name = clangTidyDiffCommand;
          runtimeInputs = [ pkgs.python3 ];
          text = ''
            exec python3 ${clangTidyDiffScript} "$@"
          '';
        };

        clangTidyFixRunner = pkgs.writeShellApplication {
          name = "nes-clang-tidy-fix";
          runtimeInputs = llvmTools;
          text = ''
            exec clang-tidy --fix-errors --fix-notes "$@"
          '';
        };

        clangTidyRunner = pkgs.writeShellApplication {
          name = "nes-clang-tidy";
          runtimeInputs = [ pkgs.coreutils pkgs.git pkgs.gnugrep pkgs.nix ];
          text = ''
            set -euo pipefail

            usage() {
              printf '%s\n' 'Run the official clang-tidy-diff.py workflow inside the Nix development shell and apply fixes in place.'
              printf '\n'
              printf '%s\n' 'Usage:' '  nix run .#clang-tidy -- [<base-ref>]'
              printf '\n'
              printf '%s\n' 'Defaults:' '  <base-ref> = origin/main'
              printf '\n'
              printf '%s\n' 'Behavior:' '  Runs clang-tidy-diff.py with --fix and clang-tidy with --fix-errors --fix-notes'
            }

            if [ ! -x ./.nix/nix-cmake.sh ] || [ ! -x ./.nix/nix-run.sh ]; then
              echo "nes-clang-tidy: run this command from the NebulaStream repository root" >&2
              exit 1
            fi

            if [ "$#" -gt 1 ]; then
              usage >&2
              exit 1
            fi

            if [ "$#" -eq 1 ] && { [ "$1" = "-h" ] || [ "$1" = "--help" ]; }; then
              usage
              exit 0
            fi

            base_ref="''${1:-origin/main}"
            jobs="$(nproc)"

            if ! git diff --name-only "$base_ref" -- '*.c' '*.cc' '*.cpp' '*.cxx' '*.h' '*.hh' '*.hpp' ':!*.inc' | grep -q .; then
              echo "nes-clang-tidy: no changed C/C++ files relative to $base_ref"
              exit 0
            fi

            # shellcheck disable=SC2016
            exec ./.nix/nix-run.sh bash -lc '
              set -euo pipefail
              base_ref="$1"
              jobs="$2"

              echo "nes-clang-tidy: configuring build/"
              ./.nix/nix-cmake.sh -GNinja -B build -DUSE_SANITIZER=none -DCMAKE_BUILD_TYPE=Debug -DNES_LOG_LEVEL=DEBUG

              echo "nes-clang-tidy: building generated headers"
              ./.nix/nix-cmake.sh --build build -j -- -k 0

              echo "nes-clang-tidy: running readability-duplicate-include pre-check with fixes against $base_ref"
              git diff -U0 "$base_ref" -- ":!*.inc" | \
                ${clangTidyDiffRunner}/bin/${clangTidyDiffCommand} \
                  -clang-tidy-binary ${clangTidyFixRunner}/bin/nes-clang-tidy-fix \
                  -p1 \
                  -path build \
                  -checks="-*,readability-duplicate-include" \
                  -config-file .clang-tidy \
                  -use-color \
                  -fix \
                  -j "$jobs"

              echo "nes-clang-tidy: running full clang-tidy diff with fixes against $base_ref"
              git diff -U0 "$base_ref" -- ":!*.inc" | \
                ${clangTidyDiffRunner}/bin/${clangTidyDiffCommand} \
                  -clang-tidy-binary ${clangTidyFixRunner}/bin/nes-clang-tidy-fix \
                  -p1 \
                  -path build \
                  -config-file .clang-tidy \
                  -use-color \
                  -fix \
                  -j "$jobs"
            ' bash "$base_ref" "$jobs"
          '';
        };

        clionSetupScript = pkgs.writeShellApplication {
          name = "clion-setup";
          runtimeInputs = [ pkgs.coreutils ];
          text = ''
            set -euo pipefail

            project_root="$(pwd -P)"

            target="$project_root/.nix/nix-run.sh"
            if [ ! -x "$target" ]; then
              printf 'clion-setup: expected executable %s/.nix/nix-run.sh\n' "$project_root" >&2
              printf 'clion-setup: run this command from the repository root after fetching the repo.\n' >&2
              exit 1
            fi

            bin_dir="$project_root/.nix"
            if [ ! -d "$bin_dir" ]; then
              printf 'clion-setup: expected directory %s/.nix to exist.\n' "$project_root" >&2
              exit 1
            fi

            if rel_target=$(realpath --relative-to="$bin_dir" "$target" 2>/dev/null); then
              link_target="$rel_target"
            else
              link_target="$target"
            fi

            created_list=""
            for tool in cc c++ clang clang++ ctest ninja gdb; do
              link="$bin_dir/$tool"
              ln -sf "$link_target" "$link"
              created_list="$created_list\n  - $link -> $link_target"
            done

            printf 'clion-setup: shims available in %s\n' "$bin_dir"
            printf '%b\n' "$created_list"
            printf '\nThese binaries re-enter the Nix dev shell on demand; point CLion at them for compilers, ctest, and ninja.\n'
          '';
        };

        # Corrosion uses a cxxbridge on PATH if its version matches the cxx crate in Cargo.lock, and runs
        # `cargo install` otherwise, which does not link inside the dev shell.
        cxxbridgeCmd = pkgs.rustPlatform.buildRustPackage rec {
          pname = "cxxbridge-cmd";
          version = "1.0.197";
          src = pkgs.fetchCrate {
            inherit pname version;
            hash = "sha256-YwSq6RUf/owLyB7UUEltxlV/SqdFufglKRUPPQi+f8c=";
          };
          cargoHash = "sha256-TWue1RHti+L23txZF/82NhWL7vi6gew3mQTRfGgKaMQ=";
        };

        # Core development tools
        buildTools = with pkgs; [
          cmake
          ninja
          pkg-config
          git
          ccache
          mold
          rustToolchain
          cxxbridgeCmd
        ];

        # LLVM toolchain with versioned symlinks for vcpkg
        clangWithVersionsDefault = pkgs.symlinkJoin {
          name = "clang-with-versions";
          paths = [ llvm.clang ];
          postBuild = ''
            ln -s $out/bin/clang $out/bin/clang-${llvmToolchainVersion}
            ln -s $out/bin/clang++ $out/bin/clang++-${llvmToolchainVersion}
          '';
        };

        clangWithVersionsLibcxx = pkgs.symlinkJoin {
          name = "clang-with-versions-libcxx";
          paths = [ llvm.libcxxClang ];
          postBuild = ''
            ln -s $out/bin/clang $out/bin/clang-${llvmToolchainVersion}
            ln -s $out/bin/clang++ $out/bin/clang++-${llvmToolchainVersion}
          '';
        };

        # LLVM toolchain
        toolchainFor = stdlib:
          let
            clangWithVersions =
              if stdlib.name == "libcxx"
              then clangWithVersionsLibcxx
              else clangWithVersionsDefault;
          in {
            inherit clangWithVersions;
            tools = [
              llvm.llvm
              clangWithVersions
              llvm.libcxx
              llvm.clang-tools # clang-format, clang-tidy
            ];
          };
        llvmTools = (toolchainFor stdlibOptions.${defaultStdlibName}).tools;

        # Development tools
        devTools = with pkgs; [
          gdb
          llvm.lldb
          python3
          jq
          (bats.withLibraries (p: [ p.bats-support p.bats-assert p.bats-file ]))
        ];

        packageInstallPhase = ''
          runHook preInstall

          mkdir -p $out/bin
          for binary in \
            nes-single-node-worker/nes-single-node-worker \
            nes-frontend/nes-frontend \
            nes-frontend/nes-frontend-embedded \
            nes-systests/systest/systest
          do
            if [ -x "$binary" ]; then
              install -Dm755 "$binary" "$out/bin/$(basename "$binary")"
            fi
          done

          mkdir -p $out/lib
          find nes-* -maxdepth 1 -type f \( -name 'lib*.a' -o -name 'lib*.so' -o -name 'lib*.so.*' \) \
            -exec sh -c 'for lib; do install -Dm644 "$lib" "$out/lib/$(basename "$lib")"; done' sh {} +

          runHook postInstall
        '';

        mkPackage = { sanitizerName, sanitizer, stdlibName, stdlib }:
          let
            mlirBinary = mlirBinaryFor {
              sanitizer = sanitizer.cmakeValue;
              stdlib = stdlib.name;
            };
            combo = {
              inherit sanitizer stdlib mlirBinary;
            };
            cmakeCtx = mkCmakeContext combo;
            toolchain = toolchainFor stdlib;
            llvmToolsVariant = toolchain.tools;
            clangWithVersionsPath = toolchain.clangWithVersions;
            cmakeFlagsList =
              [
                "-DCMAKE_BUILD_TYPE=Release"
                "-DNES_ENABLES_TESTS=ON"
                "-DUSE_BUILD_CACHE=OFF"
                "-DCMAKE_FIND_PACKAGE_PREFER_CONFIG=ON"
              ]
              ++ cmakeCommonFlags combo;
            envVars =
              sanitizer.extraEnv
              // stdlib.extraEnv
              // {
                NES_SANITIZER = sanitizer.envValue;
                NES_STDLIB = stdlib.envValue;
                NES_USE_LIBCXX = stdlib.cmakeValue;
                CC = "${clangWithVersionsPath}/bin/clang";
                CXX = "${clangWithVersionsPath}/bin/clang++";
              };
          in
          (stdenvForStdlib stdlib).mkDerivation ((rec {
            pname = "nebulastream";
            version = "unstable";
            src = ./.;

            nativeBuildInputs = buildTools;
            buildInputs =
              llvmToolsVariant
              ++ cmakeCtx.thirdPartyDeps
              ++ [ mlirBinary ]
              ++ sanitizer.extraPackages
              ++ stdlib.extraPackages;
            patches = nebulastreamPatches;

            CMAKE_PREFIX_PATH = cmakeCtx.cmakePrefixPath;
            PKG_CONFIG_PATH = cmakeCtx.pkgConfigPath;

            cmakeFlags = cmakeFlagsList;

            enableParallelBuilding = true;
            strictDeps = true;
            installPhase = packageInstallPhase;
          }) // envVars);

        mkDevShell = { sanitizerName, sanitizer, stdlibName, stdlib }:
          let
            mlirBinary = mlirBinaryFor {
              sanitizer = sanitizer.cmakeValue;
              stdlib = stdlib.name;
            };
            combo = {
              inherit sanitizer stdlib mlirBinary;
            };
            cmakeCtx = mkCmakeContext combo;
            toolchain = toolchainFor stdlib;
            llvmToolsVariant = toolchain.tools;
            clangWithVersionsPath = toolchain.clangWithVersions;
            cmakeFlagsList = ccacheFlags
              ++ [
                "-DCMAKE_PROJECT_INCLUDE=${devCmakePrelude}"
                "-DCMAKE_FIND_PACKAGE_PREFER_CONFIG=ON"
                "-DCMAKE_BUILD_RPATH=${runtimeLibraryPathCMake}"
              ]
              ++ cmakeCommonFlags combo;
            allBuildInputs =
              cmakeCtx.thirdPartyDeps
              ++ [ mlirBinary ]
              ++ sanitizer.extraPackages
              ++ stdlib.extraPackages;
            transitiveRuntimeDeps = [
              pkgs.icu
              pkgs.zlib.out
              pkgs.c-ares
              pkgs.openssl.out
              pkgs.libuuid.lib
            ];
            runtimeLibraryPath = lib.makeLibraryPath (allBuildInputs ++ transitiveRuntimeDeps);
            runtimeLibraryPathCMake = lib.concatStringsSep ";" (
              lib.unique (map (dep: "${lib.getLib dep}/lib") (allBuildInputs ++ transitiveRuntimeDeps))
            );
            envVars =
              sanitizer.extraEnv
              // stdlib.extraEnv
              // {
                NES_SANITIZER = sanitizer.envValue;
                NES_STDLIB = stdlib.envValue;
                NES_USE_LIBCXX = stdlib.cmakeValue;
                NES_USE_SYSTEM_DEPS = "ON";
                CC = "${clangWithVersionsPath}/bin/clang";
                CXX = "${clangWithVersionsPath}/bin/clang++";
              };
          in
          (mkShellForStdlib stdlib) (
            cmakeCtx.commonCmakeEnv
            // envVars
            // {
              name = "nebula-stream-${sanitizer.name}-${stdlib.name}";
              buildInputs = allBuildInputs;
              nativeBuildInputs = buildTools ++ llvmToolsVariant;
              packages = devTools;
              LLVM_TOOLCHAIN_VERSION = llvmToolchainVersion;
              CMAKE_GENERATOR = "Ninja";
              VCPKG_ENV_PASSTHROUGH = "MLIR_DIR;LLVM_DIR;CMAKE_PREFIX_PATH";
              cmakeFlags = cmakeFlagsList;
              shellHook = ''
                unset NES_PREBUILT_VCPKG_ROOT
                export LD_LIBRARY_PATH="${runtimeLibraryPath}''${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
              '' + ccacheShellHook;
            }
          );

      in
      let
        packageVariants = mkVariantAttrset mkPackage;
        devShellVariants = mkVariantAttrset mkDevShell;
        defaultOpenvino = openvinoPackages.withSanitizer {
          extraBuildInputs = stdlibOptions.${defaultStdlibName}.extraPackages;
          useLibcxx = false;
        };
      in
      {
        formatter = pkgs.nixfmt-tree;

        packages = packageVariants // {
          default = packageVariants.none;
          openvino = defaultOpenvino;
        };

        checks =
          let
            defaultStdlib = stdlibOptions.${defaultStdlibName};
            defaultSanitizer = sanitizerOptions.none;
            extraInputs = defaultSanitizer.extraPackages ++ defaultStdlib.extraPackages;
            useLibcxx = defaultStdlib.name == "libcxx";
            sanitizerArgs = {
              extraBuildInputs = extraInputs;
              inherit useLibcxx;
            };
            defaultMlirBinary = mlirBinaryFor {
              sanitizer = defaultSanitizer.cmakeValue;
              stdlib = defaultStdlib.name;
            };
            nautilusPackages = nautilusPackagesFor {
              mlirBinary = defaultMlirBinary;
              packageSet = packagesForStdlib {
                stdlib = defaultStdlib;
                sanitizer = defaultSanitizer;
                inherit extraInputs;
              };
            };
          in {
            antlr4 = antlr4Packages.withSanitizer sanitizerArgs;
            cpptrace = cpptracePackages.withSanitizer sanitizerArgs;
            argparse = argparsePackages.withSanitizer sanitizerArgs;
            libcuckoo = libcuckooPackages.withSanitizer sanitizerArgs;
            nlohmann_json = nlohmannJsonPackages.withSanitizer sanitizerArgs;
            nautilus = nautilusPackages.withSanitizer sanitizerArgs;
            openvino = openvinoPackages.withSanitizer sanitizerArgs;
          };

        apps = {
          clang-tidy = {
            type = "app";
            program = "${clangTidyRunner}/bin/nes-clang-tidy";
          };
          clion-setup = {
            type = "app";
            program = "${clionSetupScript}/bin/clion-setup";
          };
          format = {
            type = "app";
            program = "${formatRunner}/bin/nes-format";
          };
        };

        devShells = devShellVariants // { default = devShellVariants.none; };
      }
    );
}
