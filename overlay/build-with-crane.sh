#!/bin/bash
# The same overlay without a Docker daemon: append one layer holding the changed files.
# (No emulation needed on an arm64 Mac. It cannot run the Dockerfile's import check; the
# tests in tests/ run against the image's exact package set instead -- see PROD_LINEAGE.md.)
#
#   overlay/build-with-crane.sh            # writes overlay/out/image.tar, pushes nothing
#   overlay/build-with-crane.sh --push     # pushes $REPO:$TAG and prints the digest
set -euo pipefail
cd "$(dirname "$0")/.."

# The production ECR registry host. This repository is public, so it is not written down:
# set REGISTRY, or leave it unset to use the account of the current AWS credentials.
REGISTRY=${REGISTRY:-$(aws sts get-caller-identity --query Account --output text).dkr.ecr.us-east-1.amazonaws.com}
REPO=$REGISTRY/graze.social/jetstream-turbo
BASE=$REPO@sha256:eda5b5c87ee7aafa3ffae986d2aad36f80985a6cef7bbbecc60cd01f8798908a
TAG=${TAG:-20261218-reconnect-cursor-on-eda5b5c8}
APP=src/social/graze/jetstream_turbo/app
FILES=(client.py cursor.py config.py turbocharger.py)

mkdir -p overlay/out/layer/app/$APP
for f in "${FILES[@]}"; do
  install -m 0644 "$APP/$f" "overlay/out/layer/app/$APP/$f"
  TZ=UTC touch -t 202612180000 "overlay/out/layer/app/$APP/$f"
done
# root:root, fixed mtime: the layer (and so the image digest) depends only on the files.
( cd overlay/out/layer && find app -type f | LC_ALL=C sort > ../files.txt \
  && COPYFILE_DISABLE=1 tar --uid 0 --gid 0 --uname root --gname root --no-xattrs \
       -cf ../layer.tar -T ../files.txt )

if [[ "${1:-}" == "--push" ]]; then
  crane append --platform linux/amd64 -b "$BASE" -f overlay/out/layer.tar -t "$REPO:$TAG"
  crane digest "$REPO:$TAG"
else
  crane append --platform linux/amd64 -b "$BASE" -f overlay/out/layer.tar -t "$REPO:$TAG" -o overlay/out/image.tar
  echo "wrote overlay/out/image.tar (not pushed)"
fi
