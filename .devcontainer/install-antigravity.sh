#!/usr/bin/env bash
set -euo pipefail

# Official native CLI release, pinned from https://antigravity.google/cli.
# Update the release directory and both SHA-512 hashes together.
readonly version='1.5.9'
readonly release='1.5.9-4515810895593472'
readonly base_url="https://storage.googleapis.com/antigravity-public/antigravity-cli/$release"
install_dir="${ANTIGRAVITY_INSTALL_DIR:-/usr/local/bin}"

if [[ "$(uname -s)" != Linux ]]; then
    echo 'This devcontainer installer supports Linux only.' >&2
    exit 1
fi
case "$(uname -m)" in
    x86_64|amd64)
        artifact='linux-x64/cli_linux_x64.tar.gz'
        checksum='d01eb13ba7750eed18907f1ae8860864371e0ad9064415e8d033d22b4bd7b9b4e4c7f962058520b452d67db1c33163d9a889d55a7dffa159596ec6cd91a87b79'
        ;;
    aarch64|arm64)
        artifact='linux-arm/cli_linux_arm64.tar.gz'
        checksum='16c632a09b81f598f7652bc11180861f9d2ee4408ffa161dadc83b2010de7a9cd055e97b4b46cd01903e35c0e8bf21d8262462ba7c5f168cc6dada9ac3d522c0'
        ;;
    *)
        echo "Unsupported Antigravity architecture: $(uname -m)" >&2
        exit 1
        ;;
esac

if [[ -x "$install_dir/agy" ]] && [[ "$("$install_dir/agy" --version)" == "$version" ]]; then
    echo "Antigravity CLI $version is already installed."
    exit 0
fi

staging_dir="$(mktemp -d)"
trap 'rm -rf -- "$staging_dir"' EXIT
curl --fail --show-error --location --retry 3 \
    "$base_url/$artifact" -o "$staging_dir/agy.tar.gz"
printf '%s  %s\n' "$checksum" "$staging_dir/agy.tar.gz" | sha512sum --check -
tar -xzf "$staging_dir/agy.tar.gz" -C "$staging_dir" antigravity

# Install via a temporary file on the destination filesystem so an existing
# running agent is not overwritten in place. Do not modify shell profiles.
mkdir -p -- "$install_dir"
staged_binary="$(mktemp "$install_dir/.agy.XXXXXX")"
trap 'rm -rf -- "$staging_dir"; rm -f -- "$staged_binary"' EXIT
install -m 0755 "$staging_dir/antigravity" "$staged_binary"
mv -f -- "$staged_binary" "$install_dir/agy"
"$install_dir/agy" --version
