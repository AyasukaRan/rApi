<div align="center">

# [rApi](https://github.com/AyasukaRan/rApi)

**多節點 AI 閘道**

[简体中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.md) · **繁體中文** · [English](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.en.md) · [Français](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.fr.md) · [日本語](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.ja.md)

[![建置紀錄](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml/badge.svg?branch=ran)](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml)

[容器映像檔 · Linux AMD64](https://github.com/AyasukaRan/rApi/pkgs/container/rapi) · [建置紀錄](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml) · [AGPL-3.0](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE)

</div>

**rApi** 由 AyasukaRan 以 [QuantumNous/new-api](https://github.com/QuantumNous/new-api) 為基礎維護，支援跨節點請求追蹤、依通路金鑰統計用量，以及模型日誌與追蹤內容分開同步。

## 單機快速開始

執行下列指令，在本機啟動使用 SQLite 的執行個體。映像檔適用於 Linux AMD64，資料儲存在 Docker 磁碟區 `rapi-data`。

```sh
docker pull ghcr.io/ayasukaran/rapi:ran
docker run -d --name rapi \
  -p 127.0.0.1:3000:3000 \
  -v rapi-data:/data \
  ghcr.io/ayasukaran/rapi:ran
```

開啟[本機控制台](http://127.0.0.1:3000) 進行初始設定。預設僅允許本機連線，可透過[狀態端點](http://127.0.0.1:3000/api/status) 檢查服務。

### 選擇版本

`ran` 指向最新發布的映像檔。若要固定版本，請使用 `ghcr.io/ayasukaran/rapi:v1.0.13` 或建置紀錄中的映像檔摘要。歷史映像檔依發布時間從 `v1.0.0` 開始編號，原有標籤仍可用於回復舊版。

根目錄的 `docker-compose.yml` 使用上游 New API 的映像檔。部署 rApi 時請使用本頁的 GHCR 位址。發布映像檔不會自動替換執行中的服務。

## 開發與維運

[部署指令碼](https://github.com/AyasukaRan/rApi/tree/ran/deploy/home) · [監控設定](https://github.com/AyasukaRan/rApi/tree/ran/deploy/observability) · [Grafana 儀表板](https://github.com/AyasukaRan/rApi/tree/ran/experiments/grafana-dashboard)

| 分支 | 用途 |
| --- | --- |
| [`ran`](https://github.com/AyasukaRan/rApi/tree/ran) | 預設分支，用於 rApi 日常開發及發布。 |
| [`main`](https://github.com/AyasukaRan/rApi/tree/main) | 追蹤上游主分支，保留原始提交。 |
| [`feature/ran_split_exp`](https://github.com/AyasukaRan/rApi/tree/feature/ran_split_exp) | 實驗分支，用於驗證閘道元件的獨立部署。 |

<details>
<summary>複製 rApi 並檢視上游更新</summary>

複製後，`git fetch` 只會更新上游參照。確認差異後，再決定要將哪些變更合併至 `ran`。

```sh
git clone --branch ran https://github.com/AyasukaRan/rApi.git
cd rApi
git remote add -t main upstream https://github.com/QuantumNous/new-api.git
git fetch --no-tags upstream main
git log --oneline HEAD..upstream/main
```

</details>

## 原始專案與授權

<img src="https://raw.githubusercontent.com/AyasukaRan/rApi/ran/web/public/logo.png" width="24" alt="New API" align="absmiddle"> [QuantumNous/new-api](https://github.com/QuantumNous/new-api) · [LICENSE](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE) · [NOTICE](https://github.com/AyasukaRan/rApi/blob/ran/NOTICE) · [THIRD-PARTY-LICENSES.md](https://github.com/AyasukaRan/rApi/blob/ran/THIRD-PARTY-LICENSES.md)

Copyright (c) QuantumNous and contributors.

Frontend design and development by New API contributors.
