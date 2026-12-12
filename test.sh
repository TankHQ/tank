#!/bin/sh
set -eu

cargo check
pkgs=$(cargo metadata --format-version 1 --no-deps | jq -r '.packages[].name')

for pkg in $pkgs; do
    cargo test --no-run -p "$pkg" --all-targets
done

printf '%s\n' $pkgs | xargs -P4 -I{} sh -c '
    out=$(cargo test -p "$1" --all-targets 2>&1) || { printf "FAIL %s\n%s\n" "$1" "$out"; exit 1; }
    printf "PASS %s\n" "$1"
' _ {}
