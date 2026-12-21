#!/usr/bin/env bash
# Compiles and runs the C example against an unpacked C library.
#
#   ci/test-c.sh dist/libdsync-VERSION-TARGET
set -euo pipefail
pkg=$(cd "$1" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src/sub"
echo one >"$work/src/a"
echo two >"$work/src/sub/b"

flags="-std=c99 -pedantic -Wall -Wextra -Werror -I$pkg/include"
if [ "$(uname)" = Darwin ]; then
    static_libs=""
else
    static_libs="-lpthread -ldl -lm"
fi
cc $flags "$pkg/sync.c" -o "$work/shared" -L"$pkg/lib" -ldsync_c -Wl,-rpath,"$pkg/lib"
cc $flags "$pkg/sync.c" -o "$work/static" "$pkg/lib/libdsync_c.a" $static_libs
echo '#include "dsync.h"' >"$work/cxx.cpp"
c++ -fsyntax-only -Wall -Werror -I"$pkg/include" "$work/cxx.cpp"

for kind in shared static; do
    "$work/$kind" "$work/src/" "$work/$kind-dst"
    diff -r "$work/src" "$work/$kind-dst"
    if "$work/$kind" "$work/missing" "$work/none"; then
        echo "a missing source must fail" >&2
        exit 1
    fi
done
echo "C library works"
