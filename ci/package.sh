#!/usr/bin/env bash
# Builds one release archive into dist/.
#
#   ci/package.sh cli TARGET    the dsync command
#   ci/package.sh c TARGET      the C library: header, shared and static
set -euo pipefail
cd "$(dirname "$0")/.."

kind=$1
target=$2
version=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml)
out=${CARGO_TARGET_DIR:-target}/$target

# No C runtime to install next to the program on Windows.
case $target in
*-windows-msvc) export RUSTFLAGS="${RUSTFLAGS:-} -C target-feature=+crt-static" ;;
esac

case $kind in
cli)
    name=dsync-$version-$target
    cargo build --locked --release --target "$target" -p dsync-cli
    ;;
c)
    name=libdsync-$version-$target
    cargo build --locked --profile release-ffi --target "$target" -p dsync-ffi
    ;;
*)
    echo "unknown kind $kind" >&2
    exit 2
    ;;
esac

dir=dist/$name
rm -rf "$dir"
mkdir -p "$dir"
cp LICENSE CHANGELOG.md "$dir/"
python ci/licenses.py "$target" >"$dir/THIRD-PARTY-LICENSES.txt"

if [ "$kind" = cli ]; then
    cp README.md "$dir/"
    case $target in
    *-windows-*) cp "$out/release/dsync.exe" "$dir/" ;;
    *) cp "$out/release/dsync" "$dir/" ;;
    esac
else
    mkdir "$dir/include" "$dir/lib"
    cp crates/ffi/include/dsync.h "$dir/include/"
    cp docs/c.md crates/ffi/examples/sync.c "$dir/"
    lib=$out/release-ffi
    case $target in
    *-windows-*)
        # dsync_c.lib is what one links for the DLL.
        cp "$lib/dsync_c.dll" "$dir/lib/"
        cp "$lib/dsync_c.dll.lib" "$dir/lib/dsync_c.lib"
        cp "$lib/dsync_c.lib" "$dir/lib/dsync_c_static.lib"
        ;;
    *-apple-*) cp "$lib/libdsync_c.dylib" "$lib/libdsync_c.a" "$dir/lib/" ;;
    *) cp "$lib/libdsync_c.so" "$lib/libdsync_c.a" "$dir/lib/" ;;
    esac
fi

cd dist
case $target in
*-windows-*) python -m zipfile -c "$name.zip" "$name" ;;
*) tar -czf "$name.tar.gz" "$name" ;;
esac
ls -l "$name".*
