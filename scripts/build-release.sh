#!/usr/bin/env bash
# Build the server for the target platform. BuildKit runs the Rust stage on
# TARGETPLATFORM, so its rustc host triple also identifies the image architecture.
set -euo pipefail

target=${CARGO_BUILD_TARGET:-$(rustc --print host-tuple)}
cpu=${PARSEABLE_TARGET_CPU:-portable}
case "$target/$cpu" in
    x86_64-unknown-linux-gnu/portable) cpu=x86-64; cflag=-march=x86-64 ;;
    x86_64-unknown-linux-gnu/x86-64-v3) cflag=-march=x86-64-v3 ;;
    # Linux ARMv8.0 uses outlined atomics and selects LSE at runtime.
    aarch64-unknown-linux-gnu/portable) cpu=generic; cflag=-march=armv8-a ;;
    aarch64-unknown-linux-gnu/neoverse-n1) cflag=-mcpu=neoverse-n1 ;;
    aarch64-apple-darwin/portable) cpu=apple-m1; cflag=-mcpu=apple-m1 ;;
    x86_64-pc-windows-msvc/portable) cflag='' ;;
    *) echo "Unsupported release target/CPU: $target/$cpu" >&2; exit 1 ;;
esac

if [[ -n "$cflag" ]]; then
    # With an explicit --target Cargo compiles Rust build scripts and proc
    # macros for the host. cc-rs and cmake-rs read target-qualified C/C++ flags.
    if [[ -n ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
        CARGO_ENCODED_RUSTFLAGS+=${CARGO_ENCODED_RUSTFLAGS:+$'\x1f'}
        export CARGO_ENCODED_RUSTFLAGS+="-Ctarget-cpu=$cpu"
    else
        export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }-Ctarget-cpu=$cpu"
    fi
    for flags in CFLAGS CXXFLAGS; do
        key="${flags}_${target//-/_}"
        export "$key=${!key:+${!key} }$cflag"
    done
fi

exec cargo build --locked --bin parseable --target "$target" --profile "${RELEASE_PROFILE:-release-lto}" "$@"
