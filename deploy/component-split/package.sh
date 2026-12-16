#!/usr/bin/env bash
set -euo pipefail
umask 077

lab_root=/data/new-api-component-split
[[ $(hostname) == nec8 && $EUID == 0 ]]
[[ $(realpath "$(dirname "$0")/../..") == "$lab_root/source" ]]
binary=$(realpath "${1:?binary}")
source_root=$(realpath "${2:?source directory}")
tag=${3:?local experiment tag}
revision=${4:?source revision}
[[ $binary == "$lab_root/output/"* && -f $binary ]]
[[ $source_root == "$lab_root/source" || $source_root == "$lab_root/sources/"* ]]
[[ $tag =~ ^new-api:component-split-[a-zA-Z0-9_.-]+$ ]]
[[ $revision =~ ^[a-zA-Z0-9_.-]+$ ]]
exec 9>"$lab_root/locks/tool-slot-1.lock"
if ! flock -n 9; then
  exec 9>"$lab_root/locks/tool-slot-2.lock"
  flock 9
fi
builder=new-api-component-split-120-proxy
if ! docker buildx inspect "$builder" >/dev/null 2>&1; then
  docker buildx create --name "$builder" --driver docker-container \
    --driver-opt cpu-period=100000,cpu-quota=200000,memory=4g,memory-swap=4g \
    --driver-opt env.HTTP_PROXY=http://172.16.0.120:7899,env.HTTPS_PROXY=http://172.16.0.120:7899
fi
docker buildx inspect --bootstrap "$builder"
docker inspect "buildx_buildkit_${builder}0" --format '{{json .HostConfig}}' | python3 -c \
  'import json,sys; c=json.load(sys.stdin); assert c["CpuQuota"]==200000 and c["CpuPeriod"]==100000 and c["Memory"]==4294967296 and c["MemorySwap"]==4294967296 and not c.get("PortBindings")'
context=$(mktemp -d "$lab_root/output/package.XXXXXXXX")
cp "$binary" "$context/new-api"
cp "$source_root/LICENSE" "$source_root/NOTICE" "$source_root/THIRD-PARTY-LICENSES.md" "$context/"
HTTP_PROXY=http://172.16.0.120:7899 HTTPS_PROXY=http://172.16.0.120:7899 \
docker buildx --builder "$builder" build --load \
  --build-arg http_proxy=http://172.16.0.120:7899 \
  --build-arg https_proxy=http://172.16.0.120:7899 \
  --build-arg "SOURCE_REVISION=$revision" \
  --tag "$tag" --file "$lab_root/source/deploy/component-split/Dockerfile.runtime" "$context"
