<div align="center">

# [rApi](https://github.com/AyasukaRan/rApi)

**Multi-node AI gateway**

[简体中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.md) · [繁體中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.zh_TW.md) · **English** · [Français](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.fr.md) · [日本語](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.ja.md)

[![Builds](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml/badge.svg?branch=ran)](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml)

[Container image · Linux AMD64](https://github.com/AyasukaRan/rApi/pkgs/container/rapi) · [Builds](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml) · [AGPL-3.0](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE)

</div>

AyasukaRan maintains **rApi** as a multi-node edition of [QuantumNous/new-api](https://github.com/QuantumNous/new-api). It adds request tracing across nodes, per-key usage reports and independent synchronization of logs and traces.

## Run locally

Start a single instance with SQLite. The image targets Linux AMD64 and stores data in the `rapi-data` Docker volume.

```sh
docker pull ghcr.io/ayasukaran/rapi:ran
docker run -d --name rapi \
  -p 127.0.0.1:3000:3000 \
  -v rapi-data:/data \
  ghcr.io/ayasukaran/rapi:ran
```

Open the [local console](http://127.0.0.1:3000) to finish setup. The port is bound to localhost. Check the [status endpoint](http://127.0.0.1:3000/api/status) to confirm the gateway is running.

### Choose an image

The `ran` tag follows the latest published image. Pin a version with `ghcr.io/ayasukaran/rapi:v1.0.13` or use the digest from the build summary. Earlier images are numbered in release order from `v1.0.0`. Their original tags remain available for rollback.

The root `docker-compose.yml` uses the New API image. Use the GHCR address above for rApi. Publishing an image leaves running instances in place.

## Development and operations

[Deployment scripts](https://github.com/AyasukaRan/rApi/tree/ran/deploy/home) · [Monitoring configuration](https://github.com/AyasukaRan/rApi/tree/ran/deploy/observability) · [Grafana dashboard](https://github.com/AyasukaRan/rApi/tree/ran/experiments/grafana-dashboard)

| Branch | Purpose |
| --- | --- |
| [`ran`](https://github.com/AyasukaRan/rApi/tree/ran) | Default branch for rApi development and releases. |
| [`main`](https://github.com/AyasukaRan/rApi/tree/main) | Mirror of the upstream default branch. |
| [`feature/ran_split_exp`](https://github.com/AyasukaRan/rApi/tree/feature/ran_split_exp) | Experimental branch for deploying gateway components independently. |

<details>
<summary>Clone rApi and review upstream changes</summary>

Fetching updates the upstream reference. Review the changes before merging them into `ran`.

```sh
git clone --branch ran https://github.com/AyasukaRan/rApi.git
cd rApi
git remote add -t main upstream https://github.com/QuantumNous/new-api.git
git fetch --no-tags upstream main
git log --oneline HEAD..upstream/main
```

</details>

## Attribution and license

<img src="https://raw.githubusercontent.com/AyasukaRan/rApi/ran/web/public/logo.png" width="24" alt="New API" align="absmiddle"> [QuantumNous/new-api](https://github.com/QuantumNous/new-api) · [LICENSE](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE) · [NOTICE](https://github.com/AyasukaRan/rApi/blob/ran/NOTICE) · [THIRD-PARTY-LICENSES.md](https://github.com/AyasukaRan/rApi/blob/ran/THIRD-PARTY-LICENSES.md)

Copyright (c) QuantumNous and contributors.

Frontend design and development by New API contributors.
