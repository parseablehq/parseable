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

pgo_generate=${PARSEABLE_PGO_GENERATE:-}
pgo_use=${PARSEABLE_PGO_USE:-}
if [[ -n "$pgo_generate" && -n "$pgo_use" ]]; then
    echo "PARSEABLE_PGO_GENERATE and PARSEABLE_PGO_USE are mutually exclusive" >&2
    exit 1
fi
if [[ -n "$pgo_use" && ! -s "$pgo_use" ]]; then
    echo "PARSEABLE_PGO_USE must point to an existing non-empty .profdata file: $pgo_use" >&2
    exit 1
fi

append_rustflag() {
    if [[ -n ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
        CARGO_ENCODED_RUSTFLAGS+=${CARGO_ENCODED_RUSTFLAGS:+$'\x1f'}
        export CARGO_ENCODED_RUSTFLAGS+="$1"
    else
        export RUSTFLAGS="${RUSTFLAGS:+$RUSTFLAGS }$1"
    fi
}

if [[ -n "$cflag" ]]; then
    # With an explicit --target Cargo compiles Rust build scripts and proc
    # macros for the host. cc-rs and cmake-rs read target-qualified C/C++ flags.
    append_rustflag "-Ctarget-cpu=$cpu"
    for flags in CFLAGS CXXFLAGS; do
        key="${flags}_${target//-/_}"
        export "$key=${!key:+${!key} }$cflag"
    done
fi

if [[ -n "$pgo_generate" ]]; then
    mkdir -p "$pgo_generate"
    append_rustflag "-Cprofile-generate=$pgo_generate"
elif [[ -n "$pgo_use" ]]; then
    append_rustflag "-Cprofile-use=$pgo_use"
    append_rustflag "-Cllvm-args=-pgo-warn-missing-function"
fi

exec cargo build --locked --bin parseable --target "$target" --profile "${RELEASE_PROFILE:-release-lto}" "$@"
