#!/usr/bin/env bash
# Unsigned download of Argoverse 2 Sensor logs from the val or train split.
# The test split is refused.
set -euo pipefail
list=${1:?usage: fetch_av2.sh <file-with-log-ids> [val|train]}
split=${2:-val}
case "$split" in
  val|train) ;;
  *) echo "refusing split '$split': only val and train (test is reserved for M5)" >&2; exit 2 ;;
esac
dest=${DP_DATA:-$HOME/data/av2}/sensor/$split
mkdir -p "$dest"
while read -r id; do
  [ -z "$id" ] && continue
  aws s3 sync --no-sign-request --only-show-errors "s3://argoverse/datasets/av2/sensor/$split/$id/" "$dest/$id/"
  echo "fetched $id: $(find "$dest/$id" -type f | wc -l) files"
done < "$list"
