#!/usr/bin/env bash
# Console のイメージを、手元の podman でビルドして、quay.io/nmushino/datamesh-console に公開する。
#   事前に一度:  podman login quay.io   (Robot Account。トークンは、この画面にも履歴にも残さない)
#   使い方:      tools/push-image.sh            (main の、コミット済みの内容を、:<コミットの短い ID> と :latest で公開)
#                tools/push-image.sh --dry-run  (ビルドだけ。公開しない)
# クラスタ (x86_64) 向けに、linux/amd64 でビルドする。Apple シリコンの Mac では、エミュレーションで少し遅い。
set -euo pipefail
IMAGE="${IMAGE:-quay.io/nmushino/datamesh-console}"
PLATFORM="${PLATFORM:-linux/amd64}"
DRY=0; [ "${1:-}" = "--dry-run" ] && DRY=1
cd "$(dirname "$0")/.."

git diff --quiet && git diff --cached --quiet || { echo "コミットしていない変更があります。コミットしてから実行してください (どのコミットのイメージか分からなくなるため)" >&2; exit 1; }
[ -z "$(git ls-files --others --exclude-standard)" ] || { echo "追跡していないファイルがあります。コミットするか、消してください" >&2; exit 1; }
sha="$(git rev-parse --short=7 HEAD)"
if [ "$DRY" = 0 ]; then
  git fetch -q origin main
  git branch -r --contains "$sha" | grep -q 'origin/main' || { echo "コミット $sha が origin/main にありません。push してから実行してください" >&2; exit 1; }
fi

echo "ビルド: $IMAGE:$sha ($PLATFORM)"
podman build --platform "$PLATFORM" -t "$IMAGE:$sha" -t "$IMAGE:latest" .
if [ "$DRY" = 1 ]; then echo "--dry-run のため、公開しません"; exit 0; fi

podman push "$IMAGE:$sha"
podman push "$IMAGE:latest"
echo "公開しました: $IMAGE:$sha (と :latest)"
