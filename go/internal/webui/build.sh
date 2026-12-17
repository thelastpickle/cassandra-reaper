#!/usr/bin/env bash
# Copyright 2026 The Last Pickle Ltd
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Builds src/ui into go/internal/webui/dist/ (`make ui`), the steps Maven runs
# for Java (src/server/pom.xml): navbar.template.jsx -> jsx/navbar.jsx token
# replacement, npm install, npm run bower, npm run minimize; then src/ui/build
# becomes the embedded dist. The build runs in a pinned node image (webpack 4
# needs OpenSSL 1.1, so Node <= 16) on a copy of the tracked and non-ignored
# files of src/ui, so the host's node_modules and build/ are neither used nor
# touched, and nothing written is owned by root.
#
# Usage: build.sh [version]   (version defaults to "dev")
set -euo pipefail

# node:16-bullseye (Node v16.20.2, npm 8.19.4, OpenSSL 1.1.1n), multi-arch index digest.
IMAGE="node:16-bullseye@sha256:cd59a61258b82b86c1ff0ead50c8a689f6c3483c5ed21036e11ee741add419eb"

VERSION="${1:-dev}"
REPO="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
DIST="$REPO/go/internal/webui/dist"
GIT_SHA="$(git -C "$REPO" rev-parse --short HEAD)"
BUILD_DATE="$(date -u '+%Y-%m-%d %H:%M:%S')"

if ! docker info >/dev/null 2>&1; then
  echo "ui: docker is not available" >&2
  exit 1
fi

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT

echo "ui: building src/ui in $IMAGE (version=$VERSION sha=$GIT_SHA date=$BUILD_DATE)"
# The lockfile is git-ignored (.gitignore: src/ui/package-lock.json), so the
# copy has none and `npm ci` cannot run: `npm install`, as Maven does.
(cd "$REPO" && git ls-files -z --cached --others --exclude-standard -- src/ui | tar -c --null -T -) |
  docker run --rm -i \
    --user "$(id -u):$(id -g)" -e HOME=/tmp -e npm_config_cache=/tmp/.npm \
    -e VERSION="$VERSION" -e GIT_SHA="$GIT_SHA" -e BUILD_DATE="$BUILD_DATE" \
    "$IMAGE" bash -c '
      set -euo pipefail
      mkdir -p /tmp/w && cd /tmp/w && tar -x
      cd src/ui
      sed -e "s/##VERSION##/${VERSION}/g" -e "s/##GIT-SHA##/${GIT_SHA}/g" \
          -e "s/##BUILD-DATE##/${BUILD_DATE}/g" app/navbar.template.jsx > app/jsx/navbar.jsx
      npm install --no-audit --no-fund >&2
      npm run bower -- --allow-root --config.interactive=false >&2
      npm run minimize >&2
      tar -C build -c .
    ' | tar -C "$out" -x

if [ ! -f "$out/index.html" ]; then
  echo "ui: build produced no index.html" >&2
  exit 1
fi

# Replace dist's contents, keeping the tracked .gitkeep: no tracked file is modified. Without an
# index.html in dist, the binary serves the committed placeholder (placeholder/).
clear_dist() { find "$DIST" -mindepth 1 -maxdepth 1 ! -name .gitkeep -exec rm -rf {} +; }
if ! { clear_dist && cp -R "$out"/. "$DIST"/; }; then
  echo "ui: copying the build failed; clearing dist (the placeholder UI will be embedded)" >&2
  clear_dist
  exit 1
fi
echo "ui: $(find "$DIST" -type f ! -name .gitkeep | wc -l | tr -d ' ') files in $DIST"
