<div align="center">

# [rApi](https://github.com/AyasukaRan/rApi)

**Passerelle IA multinœud**

[简体中文](./README.md) · [繁體中文](./README.zh_TW.md) · [English](./README.en.md) · **Français** · [日本語](./README.ja.md)

[![Compilations](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml/badge.svg?branch=ran)](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml)

[Image du conteneur · Linux AMD64](https://github.com/AyasukaRan/rApi/pkgs/container/rapi) · [Compilations](https://github.com/AyasukaRan/rApi/actions/workflows/home-build.yml) · [AGPL-3.0](../LICENSE)

</div>

AyasukaRan maintient **rApi**, une édition de [QuantumNous/new-api](https://github.com/QuantumNous/new-api) conçue pour plusieurs nœuds. Elle permet de suivre les requêtes entre les nœuds, de mesurer la consommation par clé et de synchroniser séparément les journaux et les traces.

## Démarrage local

Lancez une instance avec SQLite. L’image cible Linux AMD64 et conserve les données dans le volume Docker `rapi-data`.

```sh
docker pull ghcr.io/ayasukaran/rapi:ran
docker run -d --name rapi \
  -p 127.0.0.1:3000:3000 \
  -v rapi-data:/data \
  ghcr.io/ayasukaran/rapi:ran
```

Ouvrez la [console locale](http://127.0.0.1:3000) pour terminer la configuration. Le port est limité à la machine locale. Vérifiez le [statut du service](http://127.0.0.1:3000/api/status).

### Choisir une version

Le tag `ran` pointe vers la dernière image publiée avec succès. Pour figer une version, utilisez `ran-<9 premiers caractères du SHA du commit>` ou le condensat indiqué dans le résumé de compilation.

Le fichier `docker-compose.yml` à la racine utilise l’image New API. Pour rApi, utilisez l’adresse GHCR ci-dessus. La publication ne remplace pas les instances en cours.

## Développement et exploitation

[Scripts de déploiement](../deploy/home/) · [Configuration de la supervision](../deploy/observability/) · [Tableau de bord Grafana](../experiments/grafana-dashboard/)

| Branche | Rôle |
| --- | --- |
| [`ran`](https://github.com/AyasukaRan/rApi/tree/ran) | Branche par défaut pour le développement et les versions de rApi. |
| [`main`](https://github.com/AyasukaRan/rApi/tree/main) | Miroir de la branche principale du projet amont. |
| [`feature/ran_split_exp`](https://github.com/AyasukaRan/rApi/tree/feature/ran_split_exp) | Branche expérimentale pour déployer séparément les composants de la passerelle. |

<details>
<summary>Cloner rApi et consulter les changements en amont</summary>

Ces commandes récupèrent et affichent les changements en amont. Examinez-les avant de les fusionner dans `ran`.

```sh
git clone --branch ran https://github.com/AyasukaRan/rApi.git
cd rApi
git remote add -t main upstream https://github.com/QuantumNous/new-api.git
git fetch --no-tags upstream main
git log --oneline HEAD..upstream/main
```

</details>

## Crédits et licence

<img src="../web/public/logo.png" width="24" alt="New API" align="absmiddle"> [QuantumNous/new-api](https://github.com/QuantumNous/new-api) · [LICENSE](../LICENSE) · [NOTICE](../NOTICE) · [THIRD-PARTY-LICENSES.md](../THIRD-PARTY-LICENSES.md)

Copyright (c) QuantumNous and contributors.

Frontend design and development by New API contributors.
