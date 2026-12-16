#!/usr/bin/env bash
set -euo pipefail
umask 077

lab_root=/data/new-api-component-split
[[ $(hostname) == nec8 && $EUID == 0 ]]
[[ $(realpath "$(dirname "$0")/../..") == "$lab_root/source" ]]
# This file is generated locally by lab.py, never copied from a production host.
source "$lab_root/lab.env"
[[ $LAB_ROOT == "$lab_root" ]]
mode=${1:?Use deps, go, test, bun-deps, bun, or fmt}
shift
owner=root
dialect=sqlite
loopback_db=false
source_root=$lab_root/source
while [[ $# -gt 0 ]]; do
  case "$1" in
    --owner) owner=${2:?}; shift 2 ;;
    --dialect) dialect=${2:?}; shift 2 ;;
    --source) source_root=${2:?}; shift 2 ;;
    --loopback-db) loopback_db=true; shift ;;
    *) break ;;
  esac
done
[[ $owner == root || $owner == runtime || $owner == jobs ]]
[[ $dialect == sqlite || $dialect == mysql || $dialect == postgres ]]
source_root=$(realpath "$source_root")
[[ $source_root == "$lab_root/source" || $source_root == "$lab_root/sources/$owner-"* ||
   ( $owner == root && $source_root == "$lab_root/sources/baseline-f6a" ) ]]
mkdir -p "$lab_root/locks" "$lab_root/output/$owner/tmp" "$lab_root/output/$owner/sqlite"
# Every agent uses these two slots; no more than two tool containers run at once.
exec 9>"$lab_root/locks/tool-slot-1.lock"
if ! flock -n 9; then
  exec 9>"$lab_root/locks/tool-slot-2.lock"
  flock 9
fi
mounts=(-v "$source_root:/src:ro" -v "$lab_root/output:/out"
        -v "$lab_root/cache/go-mod:/go/pkg/mod" -v "$lab_root/cache/go-build:/root/.cache/go-build")
options=(--rm --user 0:0 --cpus 2 --memory 4g --memory-swap 4g --pids-limit 512
         --label io.new-api.experiment=component-split-120
         --security-opt no-new-privileges --cap-drop ALL
         --log-driver json-file --log-opt max-size=5m --log-opt max-file=2
         -e GOWORK=off -e GOMAXPROCS=2 -e GOMEMLIMIT=3GiB -e CGO_ENABLED=0
         -e "TMPDIR=/out/$owner/tmp" -w /src)
case "$mode" in
  deps)
    # Network access is confined to dependency download; builds below are offline.
    docker run "${options[@]}" --network bridge "${mounts[@]}" \
      -e HTTP_PROXY="${LAB_DOWNLOAD_PROXY:-http://172.16.0.120:7899}" \
      -e HTTPS_PROXY="${LAB_DOWNLOAD_PROXY:-http://172.16.0.120:7899}" \
      "$LAB_GO_IMAGE" go mod download
    ;;
  go)
    [[ -f "$source_root/web/dist/index.html" ]] || { echo 'A separately prepared web/dist is required by the current embed contract.' >&2; exit 1; }
    docker run "${options[@]}" --network none "${mounts[@]}" -e GOPROXY=off \
      "$LAB_GO_IMAGE" go build -trimpath -o "/out/$owner/new-api" "$@" .
    ;;
  test)
    # Only the private lab network is attached; no production DSNs are inherited.
    network=new-api-component-split
    mysql_host=mysql
    pg_host=postgres
    if $loopback_db; then
      [[ $dialect == mysql || $dialect == postgres ]]
      database_id=$(docker compose --env-file "$lab_root/lab.env" -f "$lab_root/source/deploy/component-split/compose.yaml" ps -q "$dialect")
      [[ $database_id =~ ^[0-9a-f]{64}$ ]]
      docker inspect "$database_id" | python3 -c \
        'import json,sys; c=json.load(sys.stdin)[0]; assert c["Config"]["Labels"]["io.new-api.experiment"]=="component-split-120" and c["State"]["Health"]["Status"]=="healthy" and not c["HostConfig"].get("PortBindings")'
      network=container:$database_id
      if [[ $dialect == mysql ]]; then mysql_host=127.0.0.1; else pg_host=127.0.0.1; fi
    fi
    mysql_dsn="root:$LAB_DB_PASSWORD@tcp($mysql_host:3306)/component_$owner?charset=utf8mb4&parseTime=True&loc=Local"
    mysql_log_dsn="root:$LAB_DB_PASSWORD@tcp($mysql_host:3306)/component_${owner}_logs?charset=utf8mb4&parseTime=True&loc=Local"
    pg_dsn="postgres://component:$LAB_DB_PASSWORD@$pg_host:5432/component_$owner?sslmode=disable"
    pg_log_dsn="postgres://component:$LAB_DB_PASSWORD@$pg_host:5432/component_${owner}_logs?sslmode=disable"
    selected_dsn= selected_log_dsn=
    if [[ $dialect == mysql ]]; then selected_dsn=$mysql_dsn; selected_log_dsn=$mysql_log_dsn; fi
    if [[ $dialect == postgres ]]; then selected_dsn=$pg_dsn; selected_log_dsn=$pg_log_dsn; fi
    docker run "${options[@]}" --network "$network" "${mounts[@]}" -e GOPROXY=off \
      -e "TEST_TASK_DB_DIALECT=$dialect" \
      -e "TEST_MYSQL_DSN=$mysql_dsn" -e "TEST_MYSQL_LOG_DSN=$mysql_log_dsn" \
      -e "TEST_POSTGRES_DSN=$pg_dsn" -e "TEST_POSTGRES_LOG_DSN=$pg_log_dsn" \
      -e "AUDIT_MYSQL_DSN=$mysql_log_dsn" -e "AUDIT_POSTGRES_DSN=$pg_log_dsn" \
      -e "TEST_CHANNEL_SQL_DSN=$selected_dsn" \
      -e "TEST_RESPONSES_SQL_DSN=$selected_dsn" -e "TEST_RESPONSES_LOG_SQL_DSN=$selected_log_dsn" \
      -e TEST_REDIS_ADDR=redis:6379 "$LAB_GO_IMAGE" go test "$@"
    ;;
  bun-deps)
    [[ -d "$lab_root/frontend-source/web" && -d "$lab_root/frontend-source/experiments/grafana-dashboard" ]]
    docker run "${options[@]}" --network bridge \
      -v "$lab_root/frontend-source:/src" -v "$lab_root/output:/out" \
      -v "$lab_root/cache/bun:/root/.bun/install/cache" \
      -e HTTP_PROXY="${LAB_DOWNLOAD_PROXY:-http://172.16.0.120:7899}" \
      -e HTTPS_PROXY="${LAB_DOWNLOAD_PROXY:-http://172.16.0.120:7899}" \
      --entrypoint sh "$LAB_BUN_IMAGE" -ec \
      'cd /src/experiments/grafana-dashboard; bun install --frozen-lockfile; cd /src/web; bun install --frozen-lockfile'
    ;;
  bun)
    # A separate writable frontend copy avoids generated files in the frozen source.
    [[ -d "$lab_root/frontend-source/web" ]]
    docker run "${options[@]}" --network none \
      -v "$lab_root/frontend-source:/src" -v "$lab_root/output:/out" \
      -v "$lab_root/cache/bun:/root/.bun/install/cache" \
      -e DISABLE_ESLINT_PLUGIN=true -e VITE_REACT_APP_VERSION=component-split-lab \
      -w /src/web "$LAB_BUN_IMAGE" bun "$@"
    ;;
  fmt)
    [[ $# -gt 0 ]]
    for file in "$@"; do
      [[ $file == *.go && $file != /* && $file != ../* && $file != */../* && $file != *$'\n'* ]]
    done
    format_output="/out/$owner/formatted/$(date -u +%Y%m%dT%H%M%S)-$$"
    docker run "${options[@]}" --network none "${mounts[@]}" -e "FORMAT_OUTPUT=$format_output" \
      --entrypoint sh "$LAB_GO_IMAGE" -ec \
      'for file do mkdir -p "$FORMAT_OUTPUT/$(dirname "$file")"; gofmt "$file" > "$FORMAT_OUTPUT/$file"; done' sh "$@"
    printf 'Formatted files: %s%s\n' "$lab_root/output" "${format_output#/out}"
    ;;
  *) echo 'Use deps, go, test, bun-deps, bun, or fmt' >&2; exit 2 ;;
esac
