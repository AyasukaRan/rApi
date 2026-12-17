<div align="center">

# [rApi](https://github.com/AyasukaRan/rApi)

**多节点 AI 网关**

**简体中文** · [繁體中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.zh_TW.md) · [English](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.en.md) · [Français](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.fr.md) · [日本語](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.ja.md)

[![构建记录](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml/badge.svg?branch=ran)](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml)

[容器镜像 · Linux AMD64](https://github.com/AyasukaRan/rApi/pkgs/container/rapi) · [构建记录](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml) · [AGPL-3.0](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE)

</div>

**rApi** 由 AyasukaRan 基于 [QuantumNous/new-api](https://github.com/QuantumNous/new-api) 维护，支持跨节点请求追踪、按渠道 Key 统计用量，以及模型日志和追踪正文独立同步。

## 单机快速开始

运行下面的命令，在本机启动一个使用 SQLite 的实例。镜像面向 Linux AMD64，数据保存在 Docker 卷 `rapi-data` 中。

```sh
docker pull ghcr.io/ayasukaran/rapi:ran
docker run -d --name rapi \
  -p 127.0.0.1:3000:3000 \
  -v rapi-data:/data \
  ghcr.io/ayasukaran/rapi:ran
```

打开 [本机控制台](http://127.0.0.1:3000) 完成初始化。默认仅监听本机地址。可以通过 [状态接口](http://127.0.0.1:3000/api/status) 检查服务。

### 如何选择版本

`ran` 跟踪最新发布的镜像。要固定版本，可以使用 `ghcr.io/ayasukaran/rapi:v1.0.13`，或按构建记录中的镜像摘要拉取。历史镜像从 `v1.0.0` 起按发布时间编号，旧标签仍可用于回滚。

仓库根目录的 `docker-compose.yml` 使用上游 New API 镜像。部署 rApi 请使用本页的 GHCR 地址。发布镜像不会自动替换运行中的实例。

## 开发与运维

[部署脚本](https://github.com/AyasukaRan/rApi/tree/ran/deploy/home) · [监控配置](https://github.com/AyasukaRan/rApi/tree/ran/deploy/observability) · [Grafana 看板](https://github.com/AyasukaRan/rApi/tree/ran/experiments/grafana-dashboard)

| 分支 | 用途 |
| --- | --- |
| [`ran`](https://github.com/AyasukaRan/rApi/tree/ran) | 默认分支，用于 rApi 日常开发和发布。 |
| [`main`](https://github.com/AyasukaRan/rApi/tree/main) | 跟踪上游主分支，保留原始提交。 |
| [`feature/ran_split_exp`](https://github.com/AyasukaRan/rApi/tree/feature/ran_split_exp) | 实验分支，用于验证网关组件的独立部署。 |

<details>
<summary>克隆 rApi 并查看上游更新</summary>

克隆后，`git fetch` 只更新上游引用。核对差异后，再决定哪些改动合入 `ran`。

```sh
git clone --branch ran https://github.com/AyasukaRan/rApi.git
cd rApi
git remote add -t main upstream https://github.com/QuantumNous/new-api.git
git fetch --no-tags upstream main
git log --oneline HEAD..upstream/main
```

</details>

## 原项目与许可

<img src="https://raw.githubusercontent.com/AyasukaRan/rApi/ran/web/public/logo.png" width="24" alt="New API" align="absmiddle"> [QuantumNous/new-api](https://github.com/QuantumNous/new-api) · [LICENSE](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE) · [NOTICE](https://github.com/AyasukaRan/rApi/blob/ran/NOTICE) · [THIRD-PARTY-LICENSES.md](https://github.com/AyasukaRan/rApi/blob/ran/THIRD-PARTY-LICENSES.md)

Copyright (c) QuantumNous and contributors.

Frontend design and development by New API contributors.
