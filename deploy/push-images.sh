#!/bin/bash
# Datamesh Console のコンテナイメージを amd64 (OpenShift 向け) でビルドして、quay.io に公開する。
# 使い方は、datamesh-gangiperformancesuite の deploy/push-images.sh と同じ。
#
#   deploy/push-images.sh 0.3.0            :0.3.0 と :latest
#   deploy/push-images.sh dev              :dev だけ (数字で始まらないタグは latest を動かさない)
#   deploy/push-images.sh dev --no-push    ビルドだけ
#
# このディレクトリ全体がイメージに入るので、コミットしていない変更があると公開しない (ビルドだけならできる)。
# CONSOLE_IMAGE_REGISTRY で置き場所を変えられる (既定: quay.io/nmushino)。
# 先に podman login quay.io でログインしておく (書き込み権限のある Robot Account を推奨)。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REGISTRY="${CONSOLE_IMAGE_REGISTRY:-quay.io/nmushino}"
version="${1:-}"
push=1
[ "${2:-}" != --no-push ] || push=0
if [ -z "$version" ] || [[ "$version" == -* ]] || { [ -n "${2:-}" ] && [ "$push" = 1 ]; }; then
    echo "使用方法: $0 <タグ> [--no-push]" >&2
    exit 1
fi
if [ "$push" = 1 ] && ! podman login --get-login "${REGISTRY%%/*}" >/dev/null 2>&1; then
    echo "先に podman login ${REGISTRY%%/*} を実行してください" >&2
    exit 1
fi

tags=("$version")
[[ "$version" =~ ^[0-9] ]] && tags+=(latest)
if [ -n "$(git -C "$ROOT" status --porcelain 2>/dev/null)" ]; then
    if [ "$push" = 1 ]; then
        echo "コミットしていない変更や追跡していないファイルがあります。イメージは公開されるので、コミットするか消してから実行してください" >&2
        exit 1
    fi
    echo "注意: コミットしていない変更もイメージに入ります" >&2
fi

build() { # <イメージ名> <Dockerfile> <コンテキスト>
    local image="$REGISTRY/$1" t
    echo "# ${image} をビルドします"
    podman build --platform linux/amd64 -f "$2" -t "$image:$version" "$3"
    for t in "${tags[@]}"; do
        [ "$t" = "$version" ] || podman tag "$image:$version" "$image:$t"
        [ "$push" = 0 ] || podman push "$image:$t"
    done
}

build datamesh-console "$ROOT/Dockerfile" "$ROOT"
