#!/usr/bin/env bash
# Reproducible two-stage Profile-Guided Optimization (PGO) build for Parseable:
#   1. Build an instrumented binary via scripts/build-release.sh
#   2. Train it on a fast, self-contained local corpus (burst JSON ingest,
#      OTLP protobuf+JSON logs/metrics/traces, staging->Parquet conversion,
#      and SQL queries over both staging and Parquet)
#   3. Merge .profraw profiles with the llvm-profdata matching rustc's LLVM
#   4. Build the final PGO-optimized binary and fail on any missing-function
#      PGO warnings.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
build_script="$script_dir/build-release.sh"
ingest_perf_dir="$script_dir/ingest-performance"

if [[ ! -x "$build_script" ]]; then
    echo "Error: build script not found or not executable: $build_script" >&2
    exit 1
fi

host=$(rustc -vV | awk '/^host:/ {print $2}')
target=${CARGO_BUILD_TARGET:-$host}
profile=${RELEASE_PROFILE:-release-lto}

if [[ "$target" != "$host" ]]; then
    echo "Error: PGO training must execute the instrumented binary on the build host (target=$target, host=$host)" >&2
    exit 1
fi

resolve_llvm_profdata() {
    local rustc_llvm_ver rustc_llvm_major sysroot candidate profdata_ver profdata_major
    rustc_llvm_ver=$(rustc -vV | awk '/^LLVM version:/ {print $3}')
    rustc_llvm_major=${rustc_llvm_ver%%.*}
    sysroot=$(rustc --print sysroot)

    if [[ -n "${LLVM_PROFDATA:-}" ]]; then
        candidate="$LLVM_PROFDATA"
    elif [[ -x "$sysroot/lib/rustlib/$host/bin/llvm-profdata" ]]; then
        candidate="$sysroot/lib/rustlib/$host/bin/llvm-profdata"
    elif command -v "llvm-profdata-${rustc_llvm_major}" >/dev/null 2>&1; then
        candidate=$(command -v "llvm-profdata-${rustc_llvm_major}")
    elif command -v llvm-profdata >/dev/null 2>&1; then
        candidate=$(command -v llvm-profdata)
    else
        echo "Error: llvm-profdata not found. Install rustc's matching LLVM tools with:" >&2
        echo "  rustup component add llvm-tools-preview" >&2
        exit 1
    fi

    if [[ ! -x "$candidate" ]]; then
        echo "Error: llvm-profdata is not executable: $candidate" >&2
        exit 1
    fi

    profdata_ver=$("$candidate" --version 2>/dev/null \
        | sed -n 's/.*LLVM version \([0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\).*/\1/p' \
        | head -n 1)
    profdata_major=${profdata_ver%%.*}
    if [[ -z "$profdata_major" || "$profdata_major" != "$rustc_llvm_major" ]]; then
        echo "Error: llvm-profdata LLVM version mismatch: $candidate reports LLVM ${profdata_ver:-unknown}, but rustc uses LLVM ${rustc_llvm_ver}." >&2
        echo "Install the matching toolchain component with: rustup component add llvm-tools-preview" >&2
        exit 1
    fi

    printf '%s\n' "$candidate"
}

llvm_profdata=$(resolve_llvm_profdata)
echo "[pgo] Using llvm-profdata: $llvm_profdata" >&2

if [[ -n "${PARSEABLE_PGO_WORK_DIR:-}" ]]; then
    work_dir="$PARSEABLE_PGO_WORK_DIR"
    mkdir -p "$work_dir"
    keep_work_dir=1
else
    work_dir=$(mktemp -d "${TMPDIR:-/tmp}/parseable-pgo.XXXXXX")
    keep_work_dir=${PARSEABLE_PGO_KEEP_WORK_DIR:-0}
fi

cleanup() {
    if [[ "$keep_work_dir" != "1" ]]; then
        rm -rf "$work_dir"
    fi
}
trap cleanup EXIT

profraw_dir="$work_dir/profraw"
train_dir="$work_dir/train"
profdata_out="${PARSEABLE_PGO_OUT:-$work_dir/parseable.profdata}"
mkdir -p "$profraw_dir" "$train_dir" "$(dirname -- "$profdata_out")"

# Locate Cargo's target directory so this works with custom CARGO_TARGET_DIR too.
target_dir="${CARGO_TARGET_DIR:-target}"
binary_path="$target_dir/$target/$profile/parseable"

echo "[pgo] Stage 1/3: Building instrumented binary (target=$target, profile=$profile, cpu=${PARSEABLE_TARGET_CPU:-portable})" >&2
PARSEABLE_PGO_GENERATE="$profraw_dir" "$build_script" "$@"

if [[ ! -x "$binary_path" ]]; then
    echo "Error: instrumented binary not found at $binary_path" >&2
    exit 1
fi

echo "[pgo] Stage 2/3: Training instrumented binary on local workload corpus" >&2
python3 - "$binary_path" "$train_dir" "$profraw_dir" "$ingest_perf_dir" "${PARSEABLE_PGO_TRAIN_CPUS:-}" <<'PY'
import concurrent.futures
import gzip
import http.client
import json
import os
import pathlib
import signal
import socket
import struct
import subprocess
import sys
import time

binary = pathlib.Path(sys.argv[1]).resolve()
train_dir = pathlib.Path(sys.argv[2]).resolve()
profraw_dir = pathlib.Path(sys.argv[3]).resolve()
ingest_perf_dir = pathlib.Path(sys.argv[4]).resolve()
train_cpus = sys.argv[5].strip()

if ingest_perf_dir.is_dir():
    sys.path.insert(0, str(ingest_perf_dir))

from run import AUTH, fixture, identified, request, wait_ready  # noqa: E402

try:
    from otlp_fixtures import CONTENT_TYPES, SIGNALS, fixtures as otlp_fixtures_fn
    # Verify optional protobuf bindings are importable.
    otlp_fixtures_fn("logs", 1, 4, 0)
    HAVE_OTLP_PROTO_LIB = True
except Exception:
    CONTENT_TYPES = {"json": "application/json", "protobuf": "application/x-protobuf"}
    SIGNALS = ("logs", "metrics", "traces")
    HAVE_OTLP_PROTO_LIB = False


# Minimal stdlib-only OTLP protobuf/JSON fallback so pgo-train.sh stays 100%
# self-contained even when Python's opentelemetry-proto package is absent.
def _varint(value: int) -> bytes:
    out = bytearray()
    v = value & 0xFFFFFFFFFFFFFFFF
    while True:
        b = v & 0x7F
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _ld(field_num: int, payload: bytes) -> bytes:
    return _varint((field_num << 3) | 2) + _varint(len(payload)) + payload


def _vi(field_num: int, value: int) -> bytes:
    return _varint((field_num << 3) | 0) + _varint(value)


def _f64(field_num: int, value: int) -> bytes:
    return _varint((field_num << 3) | 1) + struct.pack("<Q", value)


def _dbl(field_num: int, value: float) -> bytes:
    return _varint((field_num << 3) | 1) + struct.pack("<d", value)


def _kv_pb(key: str, value) -> bytes:
    if isinstance(value, bool):
        av = _vi(2, 1 if value else 0)
    elif isinstance(value, int):
        av = _vi(3, value)
    elif isinstance(value, float):
        av = _dbl(4, value)
    else:
        av = _ld(1, str(value).encode())
    return _ld(1, key.encode()) + _ld(2, av)


def _kv_json(key: str, value) -> dict:
    if isinstance(value, bool):
        av = {"boolValue": value}
    elif isinstance(value, int):
        av = {"intValue": str(value)}
    elif isinstance(value, float):
        av = {"doubleValue": value}
    else:
        av = {"stringValue": str(value)}
    return {"key": key, "value": av}


def _stdlib_otlp_fixtures(sig: str, rows: int, width: int, batch: int, timestamp_ns: int) -> dict:
    res_attrs = [("host.name", "pgo-train-01"), ("deployment.environment.name", "training")]
    res_pb = b"".join(_ld(1, _kv_pb(k, v)) for k, v in res_attrs)
    scope_pb = _ld(1, b"pgo.telemetry") + _ld(2, b"1.0.0")
    res_json = {"attributes": [_kv_json(k, v) for k, v in res_attrs]}
    scope_json = {"name": "pgo.telemetry", "version": "1.0.0"}

    pb_items = []
    json_items = []
    for idx in range(rows):
        ts = timestamp_ns + idx * 1_000_000
        trace_id = (batch * rows + idx + 1).to_bytes(16, "big")
        span_id = (idx + 1).to_bytes(8, "big")
        attrs = [
            ("bench_batch", f"{batch:08d}"),
            ("bench_row", f"{idx:06d}"),
            ("http.response.status_code", 200),
            ("region", "us-central"),
        ]
        for f in range(width - len(attrs)):
            val = (f"service-{idx % 29}", idx + f, idx % 2 == 0, 12.5)[f % 4]
            attrs.append((f"attr_{f:02d}", val))

        if sig == "logs":
            rec_pb = (
                _f64(1, ts)
                + _f64(11, ts + 1000)
                + _vi(2, 9)
                + _ld(3, b"INFO")
                + _ld(5, _ld(1, f"Processed order {10000 + idx}".encode()))
                + b"".join(_ld(6, _kv_pb(k, v)) for k, v in attrs)
                + _ld(9, trace_id)
                + _ld(10, span_id)
            )
            pb_items.append(_ld(2, rec_pb))
            json_items.append({
                "timeUnixNano": str(ts),
                "observedTimeUnixNano": str(ts + 1000),
                "severityNumber": 9,
                "severityText": "INFO",
                "body": {"stringValue": f"Processed order {10000 + idx}"},
                "attributes": [_kv_json(k, v) for k, v in attrs],
                "traceId": trace_id.hex(),
                "spanId": span_id.hex(),
            })
        elif sig == "metrics":
            dp_pb = (
                _f64(2, ts - 1_000_000)
                + _f64(3, ts)
                + _dbl(4, (idx % 64) / 64.0)
                + b"".join(_ld(7, _kv_pb(k, v)) for k, v in attrs)
            )
            pb_items.append(_ld(1, dp_pb))
            json_items.append({
                "startTimeUnixNano": str(ts - 1_000_000),
                "timeUnixNano": str(ts),
                "asDouble": (idx % 64) / 64.0,
                "attributes": [_kv_json(k, v) for k, v in attrs],
            })
        elif sig == "traces":
            parent_id = b"\x16" * 8
            sp_pb = (
                _ld(1, trace_id)
                + _ld(2, span_id)
                + _ld(4, parent_id)
                + _ld(5, b"POST /checkout")
                + _vi(6, 2)
                + _f64(7, ts)
                + _f64(8, ts + 12_000_000)
                + b"".join(_ld(9, _kv_pb(k, v)) for k, v in attrs)
                + _ld(15, _vi(3, 1))
            )
            pb_items.append(_ld(2, sp_pb))
            json_items.append({
                "traceId": trace_id.hex(),
                "spanId": span_id.hex(),
                "parentSpanId": parent_id.hex(),
                "name": "POST /checkout",
                "kind": 2,
                "startTimeUnixNano": str(ts),
                "endTimeUnixNano": str(ts + 12_000_000),
                "attributes": [_kv_json(k, v) for k, v in attrs],
                "status": {"code": 1},
            })

    if sig == "logs":
        pb_body = _ld(1, _ld(1, res_pb) + _ld(2, _ld(1, scope_pb) + b"".join(pb_items)))
        js_body = {"resourceLogs": [{"resource": res_json, "scopeLogs": [{"scope": scope_json, "logRecords": json_items}]}]}
    elif sig == "metrics":
        metric_pb = _ld(1, b"system.cpu.utilization") + _ld(2, b"CPU utilization") + _ld(3, b"1") + _ld(5, b"".join(pb_items))
        pb_body = _ld(1, _ld(1, res_pb) + _ld(2, _ld(1, scope_pb) + _ld(2, metric_pb)))
        js_body = {"resourceMetrics": [{"resource": res_json, "scopeMetrics": [{"scope": scope_json, "metrics": [{
            "name": "system.cpu.utilization",
            "description": "CPU utilization",
            "unit": "1",
            "gauge": {"dataPoints": json_items},
        }]}]}]}
    else:
        pb_body = _ld(1, _ld(1, res_pb) + _ld(2, _ld(1, scope_pb) + b"".join(pb_items)))
        js_body = {"resourceSpans": [{"resource": res_json, "scopeSpans": [{"scope": scope_json, "spans": json_items}]}]}

    return {"json": json.dumps(js_body, separators=(",", ":")).encode(), "protobuf": pb_body}


def make_otlp_payloads(sig: str, rows: int, width: int, batch: int, timestamp_ns: int) -> dict:
    if HAVE_OTLP_PROTO_LIB:
        return otlp_fixtures_fn(sig, rows, width, batch, timestamp_ns=timestamp_ns)
    return _stdlib_otlp_fixtures(sig, rows, width, batch, timestamp_ns)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start_server(phase_name: str, data_dir: pathlib.Path, staging_dir: pathlib.Path):
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("P_")}
    env.update(
        P_ADDR=f"127.0.0.1:{port}",
        P_USERNAME="bench",
        P_PASSWORD="bench-local-only",
        P_FS_DIR=str(data_dir),
        P_STAGING_DIR=str(staging_dir),
        P_SEND_ANONYMOUS_USAGE_DATA="false",
        P_CHECK_UPDATE="false",
        P_ACTIX_NUM_WORKERS="4",
        RAYON_NUM_THREADS="4",
        RUST_LOG="warn",
        P_GRPC_PORT=str(free_port()),
        P_FLIGHT_PORT=str(free_port()),
        P_QUERY_GRPC_PORT=str(free_port()),
        LLVM_PROFILE_FILE=str(profraw_dir / f"parseable-{phase_name}-%p-%m.profraw"),
    )
    cmd = (["taskset", "-c", train_cpus] if train_cpus else []) + [str(binary), "local-store"]
    log_path = train_dir / f"server-{phase_name}.log"
    log_file = log_path.open("w")
    proc = subprocess.Popen(cmd, env=env, cwd=train_dir, stdout=log_file, stderr=subprocess.STDOUT)
    try:
        wait_ready(proc, port, train_dir)
    except Exception:
        proc.kill()
        proc.wait()
        log_file.close()
        raise
    return proc, port, log_file


def stop_server_cleanly(proc: subprocess.Popen, log_file, phase_name: str) -> None:
    try:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            rc = proc.wait(timeout=90)
            if rc != 0:
                raise RuntimeError(f"Server ({phase_name}) exited with non-zero status {rc} after SIGTERM")
    finally:
        log_file.close()


def post_otlp(conn, sig: str, stream: str, encoding: str, body: bytes, use_gzip: bool = False) -> None:
    headers = {
        "Authorization": AUTH,
        "Content-Type": CONTENT_TYPES[encoding],
        "X-P-Stream": stream,
    }
    if use_gzip:
        body = gzip.compress(body)
        headers["Content-Encoding"] = "gzip"
    conn.request("POST", f"/v1/{sig}", body, headers)
    resp = conn.getresponse()
    data = resp.read()
    if not 200 <= resp.status < 300:
        raise RuntimeError(f"OTLP POST /v1/{sig} ({encoding}) failed: {resp.status} {data[:500]!r}")


def run_query(port: int, sql: str, start_time: str = "2h", end_time: str = "now+2m"):
    payload = json.dumps({"query": sql, "startTime": start_time, "endTime": end_time}).encode()
    return json.loads(request(port, "POST", "/api/v1/query", payload))


def burst_json_ingest(port: int, stream: str, rows: int, width: int, nested: bool, count: int, workers: int) -> None:
    template = fixture(rows, width, nested)
    payloads = [identified(template, i) for i in range(count)]

    def worker(idx: int) -> None:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=90)
        try:
            for i in range(idx, count, workers):
                request(port, "POST", "/api/v1/ingest", payloads[i], stream, conn)
        finally:
            conn.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(worker, i) for i in range(workers)]
        for f in futs:
            f.result()


def run_sql_suite(port: int, label: str) -> None:
    queries = [
        "SELECT COUNT(*) AS n, COUNT(DISTINCT row_id) AS u, MIN(row_id) AS lo, MAX(row_id) AS hi FROM pgoapp",
        "SELECT service, COUNT(*) AS n, AVG(field_001) AS avg_f1 FROM pgoapp GROUP BY service",
        "SELECT request_id, row_id, message, p_timestamp FROM pgoapp ORDER BY p_timestamp DESC LIMIT 100",
        "SELECT COUNT(*) AS n FROM pgoapp WHERE message ILIKE '%handled%' AND field_002 LIKE 'value-1%'",
        "SELECT request_id, COUNT(*) AS n FROM pgowide GROUP BY request_id ORDER BY request_id LIMIT 50",
        "SELECT field_002, COUNT(*) AS n FROM pgowide WHERE field_000 > 100 GROUP BY field_002 ORDER BY n DESC LIMIT 20",
        "SELECT COUNT(*) AS n FROM pgologs",
        "SELECT severity_text, COUNT(*) AS n FROM pgologs GROUP BY severity_text",
        "SELECT COUNT(*) AS n FROM pgometrics",
        "SELECT COUNT(*) AS n FROM pgotraces",
    ]
    for _ in range(3):
        for sql in queries:
            rows = run_query(port, sql)
            if not rows:
                raise RuntimeError(f"[{label}] Empty query result for: {sql}")


data_dir = train_dir / "data"
staging_dir = train_dir / "staging"
data_dir.mkdir(parents=True, exist_ok=True)
staging_dir.mkdir(parents=True, exist_ok=True)

t0 = time.monotonic()

# Phase 1: Burst JSON ingest, OTLP protobuf+JSON ingest (all 3 signals),
# hot staging queries, then clean SIGTERM to drive staging->Parquet conversion
# and flush .profraw #1.
proc, port, log_file = start_server("phase1", data_dir, staging_dir)
try:
    burst_json_ingest(port, "pgoapp", rows=10, width=20, nested=True, count=200, workers=2)
    burst_json_ingest(port, "pgoapp", rows=1000, width=20, nested=True, count=60, workers=4)
    burst_json_ingest(port, "pgowide", rows=1000, width=58, nested=False, count=40, workers=4)

    ts_ns = time.time_ns() - 120_000_000_000
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=90)
    try:
        for sig in SIGNALS:
            stream = f"pgo{sig}"
            for batch in range(16):
                payloads = make_otlp_payloads(sig, rows=100, width=12, batch=batch, timestamp_ns=ts_ns)
                post_otlp(conn, sig, stream, "protobuf", payloads["protobuf"], use_gzip=(batch % 4 == 0))
                post_otlp(conn, sig, stream, "json", payloads["json"], use_gzip=(batch % 4 == 1))
    finally:
        conn.close()

    run_sql_suite(port, "staging")
finally:
    stop_server_cleanly(proc, log_file, "phase1")

parquet_files = list(data_dir.rglob("*.parquet"))
if not parquet_files:
    raise RuntimeError(f"Expected staging->Parquet conversion on SIGTERM, found 0 .parquet files under {data_dir}")
print(f"[pgo] Phase 1 complete ({time.monotonic() - t0:.1f}s): {len(parquet_files)} Parquet files written", file=sys.stderr)

# Phase 2: Restart against converted Parquet files to profile Parquet scanning,
# DataFusion planning/execution, Utf8View decoding, and concurrent ingest+query,
# then clean SIGTERM to flush .profraw #2.
proc, port, log_file = start_server("phase2", data_dir, staging_dir)
try:
    run_sql_suite(port, "parquet")

    # Concurrent ingest + query exercise (mirrors mixed.py).
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        f_ingest = pool.submit(burst_json_ingest, port, "pgoapp", 500, 20, True, 24, 2)
        f_query = pool.submit(run_sql_suite, port, "mixed")
        f_ingest.result()
        f_query.result()
finally:
    stop_server_cleanly(proc, log_file, "phase2")

print(f"[pgo] Phase 2 complete ({time.monotonic() - t0:.1f}s total training time)", file=sys.stderr)
PY

shopt -s nullglob
profraw_files=("$profraw_dir"/*.profraw)
shopt -u nullglob
if [[ ${#profraw_files[@]} -eq 0 ]]; then
    echo "Error: no .profraw files generated in $profraw_dir" >&2
    exit 1
fi

echo "[pgo] Merging ${#profraw_files[@]} .profraw file(s) -> $profdata_out" >&2
"$llvm_profdata" merge -o "$profdata_out" "${profraw_files[@]}"

if [[ ! -s "$profdata_out" ]]; then
    echo "Error: merged profdata file is empty: $profdata_out" >&2
    exit 1
fi

echo "[pgo] Stage 3/3: Building PGO-optimized binary" >&2
build_log="$work_dir/pgo-use-build.log"
set +e
PARSEABLE_PGO_USE="$profdata_out" "$build_script" "$@" 2>&1 | tee "$build_log"
build_rc=${PIPESTATUS[0]}
set -e

if [[ "$build_rc" -ne 0 ]]; then
    echo "Error: PGO-use build failed with exit code $build_rc" >&2
    exit "$build_rc"
fi

missing_warnings=$(grep -ci "no profile data available" "$build_log" || true)
if [[ "$missing_warnings" -gt 0 ]]; then
    echo "Error: detected $missing_warnings 'no profile data available' PGO warning(s) during build!" >&2
    grep -in "no profile data available" "$build_log" | head -n 20 >&2
    exit 1
fi

echo "[pgo] Build succeeded with 0 'no profile data available' warnings: $binary_path" >&2
