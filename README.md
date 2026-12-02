<h2 align="center">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/parseablehq/.github/main/images/logo-dark.png">
      <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/parseablehq/.github/main/images/logo.svg">
      <a href="https://www.parseable.com" target="_blank"><img src="https://raw.githubusercontent.com/parseablehq/.github/main/images/logo.svg" alt="Parseable logo" /></a>
    </picture>
</h2>

<div class="title-block" style="text-align: center;" align="center">

[![Slack](https://img.shields.io/badge/slack-brightgreen.svg?logo=slack&label=Community&style=flat&color=%2373DC8C&)](https://logg.ing/community)
[![Docs](https://img.shields.io/badge/stable%20docs-parseable.com%2Fdocs-brightgreen?style=flat&color=%2373DC8C&label=Docs)](https://logg.ing/docs)
[![Build](https://img.shields.io/github/checks-status/parseablehq/parseable/main?style=flat&color=%2373DC8C&label=Build)](https://github.com/parseablehq/parseable/actions)

**[Introduction](https://www.parseable.com/docs/introduction) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Docs](https://parseable.com/docs) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Features](https://www.parseable.com/docs/features) &nbsp;&nbsp;&bull;&nbsp;&nbsp;**
**[Benchmarks](https://www.parseable.com/docs/benchmarks) &nbsp;&nbsp;&nbsp;&nbsp;**

</div>

Parseable is an open source, columnar data lake platform - purpose built for observability. Send logs, metrics & traces to Parseable via popular logging agents, OpenTelemetry, Kafka, eBPF or other integrations. Use native observability features like alerting, dashboards, anomaly detection, APM, PromQL & SQL - all within a single binary.

## Why Parseable?

Purpose built for observability and designed around proven data engineering patterns, Parseable gives you everything you need to make sense of your telemetry data, right out of the box.

Some of the key highlights include:

- [Data lake architecture](https://www.parseable.com/docs/architecture): Stateless compute over object storage as the backing store. Storage and compute scale independently, so you're not paying for one to grow the other.

- [Fully featured](https://www.parseable.com/docs/features): Parseable is feature complete with alerting, dashboards, anomaly detection, APM, and more, all from a single binary without stitching together multiple tools.

- [Agent ready](https://www.parseable.com/docs/integrations#ai-agents--llms): Whether you need to observe your AI agents or use LLMs to analyze your telemetry data, Parseable supports both natively.

- [OpenTelemetry native](https://www.parseable.com/docs/ingest-data/otel): With native OTel support, you can send telemetry data to Parseable without any custom modifications or plugins. Parseable can be used as a drop-in replacement for your existing OpenTelemetry Collector setup.

## Quickstart

Download the latest published binary from this fork (`VibeEngineeringAI/parseable`).
The installer requires a published release containing the asset for your platform;
it will fail if one is unavailable. On x86-64 Linux, the installer selects the
`-v3` asset when glibc reports x86-64-v3 support. Older CPUs, older loaders,
and releases without the v3 asset use the portable binary. To force a portable
installation, replace `| sh` below with `| PARSEABLE_PORTABLE=1 sh`.

```bash
curl -fsSL https://raw.githubusercontent.com/VibeEngineeringAI/parseable/main/scripts/download.sh | sh
```

<details> 
<summary>For Windows</summary>

```pwsh
powershell -c "irm https://raw.githubusercontent.com/VibeEngineeringAI/parseable/main/scripts/download.ps1 | iex"
```
</details>

Once you have Parseable running, ingest data with the command below. This will send logs to the `demo` stream. You can see the logs in the dashboard.

```bash
curl --location --request POST 'http://localhost:8000/api/v1/ingest' \
--header 'X-P-Stream: demo' \
--header 'Authorization: Basic YWRtaW46YWRtaW4=' \
--header 'Content-Type: application/json' \
--data-raw '[
    {
        "id": "434a5f5e-2f5f-11ed-a261-0242ac120002",
        "datetime": "24/Jun/2022:14:12:15 +0000",
        "host": "153.10.110.81"
    }
]'
```

Access the UI at http://localhost:8000. Log in with the default credentials `admin` / `admin`.

Source builds of this fork include a [community PromQL query API](docs/promql.md) for OTLP metrics, with instant and range queries and no Enterprise dependency. See the guide for the supported language subset and limits.

For production deployments, refer to the [installation guide ↗︎](https://www.parseable.com/docs/self-hosted/installation) for best practices and hardening tips.

> [!TIP]
> Try out the [Parseable cloud](https://app.parseable.com) — 14 days free trial, no credit card required.

## Contributing

Pull requests use the [CI workflow](.github/workflows/ci.yaml) on GitHub-hosted
Ubuntu 24.04 runners. It selects frontend, Rust, and integration jobs from
the changed paths and reports one aggregate `CI passed` check. Frontend changes
still exercise the embedded UI through the integration image; Rust-only changes
skip the browser suite. A newer PR commit cancels its superseded CI run.

Browser tests run in four shards alongside production and Storybook checks.
Clippy runs alongside Rust tests. Integration builds one cached Docker image and
shares it between standalone and distributed Quest jobs. PRs keep Quest's
functional tests but exclude its six sustained k6 tests. Pushes to `main` and the
nightly run (06:17 UTC) run the full Quest load suite and upload Rust coverage.
Manual CI runs can select `full` to exercise those checks before merging.

Linux x86-64 releases include portable and x86-64-v3 binaries for both the
standard server and Kafka. The portable binaries retain their original asset
names. The optimized names end in `-v3` and `-v3-kafka`. Linux ARM64 keeps
the ARMv8.0 baseline and uses outlined atomics to take advantage of LSE on
capable CPUs. Apple Silicon releases target M1, including for native C/C++
dependencies.

The production Dockerfiles use fat LTO and default to portable Linux builds.
For a v3-only image, use
`docker buildx build --platform linux/amd64 --build-arg PARSEABLE_TARGET_CPU=x86-64-v3 .`.
For ARM64 fleets with a Neoverse N1 CPU floor, use `--platform linux/arm64`
with `--build-arg PARSEABLE_TARGET_CPU=neoverse-n1`.
The Kafka Dockerfile accepts the same CPU argument alongside its `LIB_DIR` argument.

Opt-in Profile-Guided Optimization (PGO) is supported by `scripts/build-release.sh`
via `PARSEABLE_PGO_GENERATE=/path/to/raw-dir` (instrumented build; always run with
`LLVM_PROFILE_FILE=/path/to/raw-dir/pgo-%p-%m.profraw` and graceful `SIGTERM`
shutdown, then merge with `llvm-profdata merge -o merged.profdata /path/to/raw-dir`)
and `PARSEABLE_PGO_USE=/path/to/merged.profdata`. PGO stays opt-in because training
corpus balance strongly affects small-batch burst ingest versus query/mixed workloads.

Release builds cache Rust dependencies per target, CPU tier, feature set, and profile.
The manual release workflow defaults to the existing fat-LTO profile. Its
`release-thin-lto` option is an experiment that only uploads workflow artifacts;
it accepts a tag, branch, or commit containing that Cargo profile and never
publishes release assets or images. Compare build times and runtime benchmarks
on the same source revision before changing the production profile.

<a href="https://github.com/parseablehq/parseable/graphs/contributors"><img src="https://contrib.rocks/image?repo=parseablehq/parseable" alt="Contributors" /></a>

[Contribution guide ↗︎](https://github.com/parseablehq/parseable/blob/main/CONTRIBUTING.md)

## Verify images

Parseable builds are attested for build provenance and integrity using the [attest-build-provenance](https://github.com/actions/attest-build-provenance) action. The attestations can be verified by having the latest version of [GitHub CLI](https://github.com/cli/cli/releases/latest) installed in your system. Then, execute the following command:

```sh
gh attestation verify PATH/TO/YOUR/PARSEABLE/ARTIFACT-BINARY -R parseablehq/parseable
```

### Editable frontend

The React/TypeScript frontend and reusable component library live in
[`frontend/`](frontend/README.md), with Logs Explore, SQL, datasets, dashboards,
Storybook, and browser tests. Billing and payment collection are excluded.

Parseable embeds only this native frontend and serves it at `/`. Links to the
earlier `/next/` mount redirect to the same path at the root. Classic Prism assets
are no longer downloaded or embedded; `P_UI_ROOT=classic` is rejected with
migration instructions. Docker images and build/release workflows build native
assets with Node 24 and embed `frontend/dist` through `NEXT_ASSETS_PATH`.
To build locally from the repository root:

```sh
(cd frontend && npm ci && npm run build)
NEXT_ASSETS_PATH="$PWD/frontend/dist" cargo build --release
```

Missing native assets fail the build. For backend-only debug development, explicitly
use `P_BUILD_NO_UI=1 cargo run -- local-store` with `NEXT_ASSETS_PATH` unset; UI
requests then explain that the UI is disabled. This mode cannot be used for release
builds. `/api/v1/about` reports `native-<server version>` or `disabled` as the UI
version, alongside the server commit/build metadata.

To run this checkout in Docker:

```sh
docker compose -f compose.yaml -f compose.source.yaml up -d --build
```

`docker compose up` alone uses the prebuilt upstream image from `compose.yaml`;
it does not build this checkout and can still show the old UI. The source override
uses the existing named data/staging volumes.

See the [native UI retirement notes](docs/native-ui.md) and
[frontend build instructions](frontend/README.md#build-and-embed-in-parseable)
for compatibility, backend development and PowerShell details.
