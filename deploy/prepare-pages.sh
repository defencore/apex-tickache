#!/usr/bin/env bash
set -euo pipefail

# A new directory prevents stale files or a local cache from entering Pages.
out=${1:?Pass a new output directory}
cd "$(dirname "$0")/.."
node --check web/app.js
node --check web/api.js
node --check web/history.js
node --check web/calendar.js
node --check web/saved.js
node --check web/schemas.js
mkdir "$out"
for asset in index.html styles.css mark.svg app.js api.js saved.js calendar.js history.js schemas.js schemas.json history-schemas.json CNAME; do
  if [[ ! -s "web/$asset" || -L "web/$asset" || ! -f "web/$asset" ]]; then
    echo "Expected a nonempty public file at web/$asset" >&2
    exit 1
  fi
  install -m 0644 "web/$asset" "$out/$asset"
done
for diagram in exchange-coverage.drawio.png service-flow.drawio.png history-coverage.drawio.png history-flow.drawio.png; do
  [[ -s "docs/$diagram" && -f "docs/$diagram" && ! -L "docs/$diagram" ]]
  install -m 0644 "docs/$diagram" "$out/$diagram"
done
