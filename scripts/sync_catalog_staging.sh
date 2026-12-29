#!/usr/bin/env bash
# Run on the ECS host. Only normalized goods and shop events travel through the pipe.
set -euo pipefail
cd "$(dirname "$0")"
code=$(cat sync_catalog_staging.py)
source_gateway=ttt-youzan-gateway-prod-gateway-api-1
test_gateway=ttt-youzan-gateway-test-gateway-api-1
test_delivery=ttt-delivery-test-delivery-api-1
export_events() { docker exec "$source_gateway" python -c "$code" export; }
if [[ $# == 0 ]]; then
  export_events | docker exec -i "$test_gateway" python -c "$code" plan |
    docker exec -i "$test_delivery" python -c "$code" validate
elif [[ $# == 2 && $1 == --apply && $2 =~ ^[a-f0-9]{64}$ ]]; then
  export_events | docker exec -i "$test_gateway" python -c "$code" apply --batch "$2"
else
  echo "Usage: $0 [--apply <dry-run batch>]" >&2
  exit 2
fi
