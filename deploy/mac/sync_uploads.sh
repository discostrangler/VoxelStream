#!/bin/bash
# Review-app uploads (store/uploads/) are written by the review app on the homelab, but the Mac
# worker serves `split=upload` studies from ITS store. Run this on the HOMELAB: it keeps the Mac's
# copy current within ~5 s, so UI uploads still get real MPS drafts.
#
#     nohup bash deploy/mac/sync_uploads.sh > runs/uploads_sync.log 2>&1 &
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
MAC="${NS_MAC:-pxndey@100.90.215.65}"
REMOTE="${NS_MAC_ROOT:-dev/bigdata-project-prod}/store/uploads"

while true; do
  rsync -az --no-perms --omit-dir-times "$ROOT/store/uploads/" "$MAC:$REMOTE/" 2>/dev/null
  sleep 5
done
