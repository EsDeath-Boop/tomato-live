#!/usr/bin/env bash
# Sign and send a payment.succeeded event, the way the mock provider does.
#   ./scripts/sign-webhook.sh <base-url> <order-id> <amount> [secret]
set -euo pipefail
BASE="${1:?base url}"; ORDER="${2:?order id}"; AMOUNT="${3:?amount}"
SECRET="${4:-whsec_aiopen_r2_test}"
BODY=$(printf '{"id":"evt_%s","type":"payment.succeeded","data":{"order_id":"%s","amount":%s}}' \
  "$(date +%s)$RANDOM" "$ORDER" "$AMOUNT")
TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" -hex | awk '{print $NF}')
curl -sS -X POST "$BASE/api/payments/webhook" \
  -H 'Content-Type: application/json' \
  -H "X-Signature: t=$TS,v1=$SIG" \
  --data-raw "$BODY"
echo
