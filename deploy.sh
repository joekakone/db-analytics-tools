#!/usr/bin/env bash
# Build, deploy and publish the db-analytics-tools UI Docker image.
#
# The image version is read from db_analytics_tools/__init__.py (single source of truth).
# Dockerfile.ui installs the package from PyPI: this version must already be published there.
set -euo pipefail

cd "$(dirname "$0")"

IMAGE="joekakone/db-analytics-tools-ui"
VERSION="$(sed -nE 's/^__version__[[:space:]]*=[[:space:]]*"([^"]+)".*/\1/p' db_analytics_tools/__init__.py)"

if [ -z "$VERSION" ]; then
    echo "Unable to read __version__ from db_analytics_tools/__init__.py" >&2
    exit 1
fi
echo "Deploying ${IMAGE}:${VERSION}"

docker compose down #-v

docker build --no-cache \
    -f Dockerfile.ui \
    --build-arg DBAT_VERSION="${VERSION}" \
    -t "${IMAGE}:${VERSION}" \
    -t "${IMAGE}:latest" \
    .

docker compose up -d

docker push "${IMAGE}:${VERSION}"
docker push "${IMAGE}:latest"
