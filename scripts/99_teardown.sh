#!/usr/bin/env bash
set -euo pipefail

CLUSTER_NAME="crm-cloudnative"
echo "Deleting Kind cluster '${CLUSTER_NAME}' (other clusters remain untouched)..."
kind delete cluster --name "${CLUSTER_NAME}"
echo "Done."
