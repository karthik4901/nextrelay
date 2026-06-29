#!/usr/bin/env bash
# Deploy NextRelay relay-node to Fly and wire crix-api.
# Prerequisite: fly auth login
set -euo pipefail

RELAY_APP="${RELAY_APP:-crix-relay}"
API_APP="${API_APP:-crix-api}"
RELAY_URL="${RELAY_URL:-https://${RELAY_APP}.fly.dev}"

if ! fly auth whoami &>/dev/null; then
  echo "Run: fly auth login"
  exit 1
fi

SECRET="${NEXTRELAY_PUBLISH_SECRET:-$(openssl rand -hex 24)}"
echo "NEXTRELAY_PUBLISH_SECRET=$SECRET"
echo "(Save this secret — set the same value on both apps.)"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RELAY_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
API_ROOT="$(cd "$RELAY_ROOT/../Crix-backend" && pwd)"

echo "==> Creating Fly app $RELAY_APP (if needed)"
fly apps create "$RELAY_APP" 2>/dev/null || true

echo "==> Deploying relay-node"
cd "$RELAY_ROOT"
fly secrets set "NEXTRELAY_PUBLISH_SECRET=$SECRET" -a "$RELAY_APP"
fly deploy -a "$RELAY_APP"

echo "==> Wiring $API_APP"
fly secrets set \
  "NEXTRELAY_URL=$RELAY_URL" \
  "NEXTRELAY_PUBLISH_SECRET=$SECRET" \
  -a "$API_APP"

echo "==> Deploying API"
cd "$API_ROOT"
fly deploy -a "$API_APP"

echo "==> Smoke checks"
curl -fsS "$RELAY_URL/health" && echo " relay OK"
curl -fsS "https://${API_APP}.fly.dev/health" && echo " api OK"

echo ""
echo "Done. Flutter clients will receive relay_url=$RELAY_URL from POST /realtime/token"
