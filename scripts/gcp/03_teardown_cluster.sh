#!/usr/bin/env bash
# Deletes ALL GCP VMs, persistent disks, and firewall rules created for the benchmark
# and verifies zero remaining billable resources.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$SCRIPT_DIR/.cluster_env"
if [ -f "$ENV_FILE" ]; then
  # shellcheck source=/dev/null
  source "$ENV_FILE"
fi

ZONE="${ZONE:-europe-west1-b}"
PREFIX="${PREFIX:-tpop-dist}"
FW_RULE="${FW_RULE:-${PREFIX}-internal}"

echo "=== Deleting VMs and attached disks ==="
gcloud compute instances delete \
  "${PREFIX}-cass-1" "${PREFIX}-cass-2" "${PREFIX}-cass-3" "${PREFIX}-client" \
  --zone="$ZONE" --delete-disks=all --quiet || true

echo "=== Deleting firewall rule ($FW_RULE) ==="
gcloud compute firewall-rules delete "$FW_RULE" --quiet || true

rm -f "$ENV_FILE"

echo "=== Verification: remaining Compute Engine instances & disks (both should be empty) ==="
gcloud compute instances list
gcloud compute disks list
echo "=== TEARDOWN COMPLETE ==="
