<div align="center">

# [rApi](https://github.com/AyasukaRan/rApi)

**マルチノード AI ゲートウェイ**

[简体中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.md) · [繁體中文](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.zh_TW.md) · [English](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.en.md) · [Français](https://github.com/AyasukaRan/rApi/blob/ran/.github/README.fr.md) · **日本語**

[![ビルド履歴](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml/badge.svg?branch=ran)](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml)

[コンテナイメージ · Linux AMD64](https://github.com/AyasukaRan/rApi/pkgs/container/rapi) · [ビルド履歴](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml) · [AGPL-3.0](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE)

</div>

**rApi** は、AyasukaRan が [QuantumNous/new-api](https://github.com/QuantumNous/new-api) をベースに開発しているマルチノード版です。ノード間でのリクエスト追跡、チャネルのキーごとの使用量集計、モデルログとトレースの個別同期に対応しています。

## ローカルで起動する

SQLite を使うインスタンスを 1 つ起動します。イメージは Linux AMD64 向けです。データは Docker ボリューム `rapi-data` に保存されます。

```sh
docker pull ghcr.io/ayasukaran/rapi:ran
docker run -d --name rapi \
  -p 127.0.0.1:3000:3000 \
  -v rapi-data:/data \
  ghcr.io/ayasukaran/rapi:ran
```

[ローカルの管理画面](http://127.0.0.1:3000) で初期設定を完了してください。ポートはローカルホストにのみ公開されます。[ステータス API](http://127.0.0.1:3000/api/status) で稼働状況を確認できます。

### バージョンの選択

`ran` は最新の公開イメージを指します。バージョンを固定するには `ghcr.io/ayasukaran/rapi:v1.0.13` またはビルド概要のダイジェストを指定してください。過去のイメージにも公開順に `v1.0.0` から番号を付けています。ロールバックには従来のタグも使えます。

ルートの `docker-compose.yml` では New API のイメージを使用しています。rApi には上記の GHCR アドレスを使ってください。イメージを公開しても稼働中のインスタンスは切り替わりません。

## 開発と運用

[デプロイスクリプト](https://github.com/AyasukaRan/rApi/tree/ran/deploy/home) · [監視設定](https://github.com/AyasukaRan/rApi/tree/ran/deploy/observability) · [Grafana ダッシュボード](https://github.com/AyasukaRan/rApi/tree/ran/experiments/grafana-dashboard)

| ブランチ | 用途 |
| --- | --- |
| [`ran`](https://github.com/AyasukaRan/rApi/tree/ran) | rApi の開発とリリースに使う既定のブランチです。 |
| [`main`](https://github.com/AyasukaRan/rApi/tree/main) | 上流のメインブランチをそのまま追跡します。 |
| [`feature/ran_split_exp`](https://github.com/AyasukaRan/rApi/tree/feature/ran_split_exp) | ゲートウェイの各コンポーネントを個別にデプロイするための実験用ブランチです。 |

<details>
<summary>rApi のクローンと上流の変更の確認</summary>

次のコマンドで上流の変更を取得して一覧を表示します。内容を確認してから `ran` にマージしてください。

```sh
git clone --branch ran https://github.com/AyasukaRan/rApi.git
cd rApi
git remote add -t main upstream https://github.com/QuantumNous/new-api.git
git fetch --no-tags upstream main
git log --oneline HEAD..upstream/main
```

</details>

## 原著者とライセンス

<img src="https://raw.githubusercontent.com/AyasukaRan/rApi/ran/web/public/logo.png" width="24" alt="New API" align="absmiddle"> [QuantumNous/new-api](https://github.com/QuantumNous/new-api) · [LICENSE](https://github.com/AyasukaRan/rApi/blob/ran/LICENSE) · [NOTICE](https://github.com/AyasukaRan/rApi/blob/ran/NOTICE) · [THIRD-PARTY-LICENSES.md](https://github.com/AyasukaRan/rApi/blob/ran/THIRD-PARTY-LICENSES.md)

Copyright (c) QuantumNous and contributors.

Frontend design and development by New API contributors.
