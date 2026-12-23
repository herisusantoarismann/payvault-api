#!/usr/bin/env bash
# End-to-end demo against a running API with the mock gateway enabled:
#   register two users -> top up a wallet -> transfer -> checkout -> pay.
# The payment gateway's webhooks are simulated by signing them with WEBHOOK_HMAC_SECRET.
#
# Requires: curl, jq, openssl. Seed products first (scripts/seed.sql).
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
# Use the same secret as the API: the environment, then .env, then the .env.example default.
if [[ -z "${WEBHOOK_HMAC_SECRET:-}" && -f .env ]]; then
  WEBHOOK_HMAC_SECRET="$(grep -E '^WEBHOOK_HMAC_SECRET=' .env | tail -n1 | cut -d= -f2- | tr -d '\r"' || true)"
fi
WEBHOOK_HMAC_SECRET="${WEBHOOK_HMAC_SECRET:-dev-webhook-hmac-secret-change-me}"
PASSWORD="DemoPass123!"
RUN_ID="$(date +%s)"
JAR_ALICE="$(mktemp)"
JAR_BOB="$(mktemp)"
trap 'rm -f "$JAR_ALICE" "$JAR_BOB"' EXIT

step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }

# Random UUID v4 (the API requires a UUID Idempotency-Key).
uuid() {
  local h
  h="$(openssl rand -hex 16)"
  printf '%s-%s-4%s-%x%s-%s\n' "${h:0:8}" "${h:8:4}" "${h:13:3}" \
    $(( (16#${h:16:1} & 3) | 8 )) "${h:17:3}" "${h:20:12}"
}

# call METHOD PATH COOKIE_JAR [JSON_BODY] -> response body; exits on non-2xx.
call() {
  local method="$1" path="$2" jar="$3" body="${4:-}"
  local args=(-sS --fail-with-body -X "$method" "$BASE_URL$path" -b "$jar" -c "$jar"
    -H "Content-Type: application/json")
  if [[ "$method" == "POST" ]]; then
    args+=(-H "Idempotency-Key: $(uuid)")
  fi
  if [[ -n "$body" ]]; then
    args+=(-d "$body")
  fi
  curl "${args[@]}"
}

# Simulates the payment gateway calling our webhook for an order or a top-up.
gateway_webhook() {
  local reference_id="$1" event="$2" amount="$3" body signature
  body="$(jq -nc --arg id "$reference_id" --arg ev "$event" --argjson amount "$amount" \
    '{reference_id: $id, event: $ev, amount: $amount}')"
  signature="$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$WEBHOOK_HMAC_SECRET" | awk '{print $NF}')"
  curl -sS --fail-with-body -X POST "$BASE_URL/api/webhooks/payment" \
    -H "Content-Type: application/json" -H "X-Signature: $signature" -d "$body"
  echo
}

register_and_login() {
  local email="$1" jar="$2" user_id
  user_id="$(call POST /api/auth/register "$jar" \
    "{\"email\":\"$email\",\"password\":\"$PASSWORD\"}" | jq -r '.data.id')"
  call POST /api/auth/login "$jar" "{\"email\":\"$email\",\"password\":\"$PASSWORD\"}" >/dev/null
  echo "$user_id"
}

balance() { call GET /api/wallet "$1" | jq -r '.data.balance'; }

step "Register and log in alice and bob"
register_and_login "alice+$RUN_ID@demo.local" "$JAR_ALICE" >/dev/null
BOB_ID="$(register_and_login "bob+$RUN_ID@demo.local" "$JAR_BOB")"
echo "alice balance: $(balance "$JAR_ALICE") IDR"

step "Alice tops up 500000 IDR (the gateway returns a payment link)"
TOPUP="$(call POST /api/wallet/topups "$JAR_ALICE" '{"amount":500000}')"
TOPUP_ID="$(jq -r '.data.id' <<<"$TOPUP")"
jq '.data | {id, status, payment_url}' <<<"$TOPUP"

step "Gateway: top-up PAID (sent twice, as gateways retry; credited once)"
gateway_webhook "$TOPUP_ID" PAID 500000
gateway_webhook "$TOPUP_ID" PAID 500000
echo "alice balance: $(balance "$JAR_ALICE") IDR"

step "Alice transfers 120000 IDR to bob"
call POST /api/wallet/transfer "$JAR_ALICE" "{\"to_user_id\":\"$BOB_ID\",\"amount\":120000}" \
  | jq '.data | {transaction_id, amount, balance_after}'
echo "alice: $(balance "$JAR_ALICE") IDR, bob: $(balance "$JAR_BOB") IDR"

step "Alice's ledger (append-only, every transaction sums to zero)"
call GET /api/wallet "$JAR_ALICE" | jq -c '.data.entries[] | {entry_type, amount}'

step "Bob checks out the cheapest product"
PRODUCT="$(call GET /api/products "$JAR_BOB" | jq -c '.data.items | min_by(.price_idr)')"
if [[ "$PRODUCT" == "null" ]]; then
  echo "No products found. Run scripts/seed.sql first." >&2
  exit 1
fi
PRODUCT_ID="$(jq -r '.id' <<<"$PRODUCT")"
PRICE="$(jq -r '.price_idr' <<<"$PRODUCT")"
ORDER="$(call POST /api/checkout "$JAR_BOB" \
  "{\"items\":[{\"product_id\":$PRODUCT_ID,\"qty\":1}],\"expected_total\":$PRICE}")"
ORDER_ID="$(jq -r '.data.id' <<<"$ORDER")"
jq '.data | {id, status, total_amount, payment_url}' <<<"$ORDER"

step "Gateway: order PAID"
gateway_webhook "$ORDER_ID" PAID "$PRICE"
call GET /api/orders "$JAR_BOB" | jq -c '.data.items[0] | {id, status, total_amount}'

step "Done"
