#!/usr/bin/env bash
# File: deploy/propsight/verify.sh
# Author: Asifur Rahman
# Purpose: Checks a live PropSight API behind floodGate: health, limit headers, 429s, forged client IPs, and that /metrics is not public.
#
# Usage: deploy/propsight/verify.sh https://propsight-api.onrender.com
#
# It sends about 25 requests. The chat requests carry no question, so
# PropSight rejects them before calling the AI model: they cost nothing and
# use none of the daily AI quota.
set -uo pipefail

API=${1:?usage: verify.sh <API base URL>}
API=${API%/}
fail=0
pass() { printf '  ok    %s\n' "$1"; }
bad() { printf '  FAIL  %s\n' "$1"; fail=1; }

header() { # url header [curl args...]: that header's value, or empty
  local url=$1 name=$2
  shift 2
  curl -s -D - -o /dev/null "$@" "$url" | tr -d '\r' | awk -v n="$(echo "$name" | tr 'A-Z' 'a-z')" -F': ' 'tolower($1) == n { print $2 }'
}

echo "1. /health is answered and never limited (Render's health check, UptimeRobot)"
codes=""
for _ in $(seq 10); do codes+="$(curl -s -o /dev/null -w '%{http_code}' "$API/health") "; done
[ "$codes" = "$(printf '200 %.0s' $(seq 10))" ] && pass "10 x /health: $codes" || bad "10 x /health: $codes"
[ -z "$(header "$API/health" RateLimit-Limit)" ] && pass "/health has no RateLimit headers (exempt)" || bad "/health has RateLimit headers"

echo "2. Pages are served through floodGate"
limit=$(header "$API/markets" RateLimit-Limit)
[ "$limit" = 60 ] && pass "/markets has RateLimit-Limit: 60 (the default rule's burst)" || bad "/markets RateLimit-Limit is '$limit', want 60"

echo "3. A forged CF-Connecting-IP never decides who the caller is"
# Each request claims to come from a different visitor. Two outcomes are
# safe: Cloudflare refuses a visitor-supplied CF-Connecting-IP outright (403,
# "error code: 1000", which is what it does in front of Render), or it
# overwrites the header, so all six are one visitor and the ai-chat rule
# (burst 2) refuses all but two. Anything else means the forgery got through.
codes="" edge403=0
for i in $(seq 6); do
  out=$(curl -s -D - -o /dev/null -X POST -H "CF-Connecting-IP: 203.0.113.$((RANDOM % 250 + 1))" "$API/agent/chat" | tr -d '\r')
  code=$(awk 'NR == 1 { print $2 }' <<<"$out")
  codes+="$code "
  if [ "$code" = 403 ] && grep -qi '^server: cloudflare' <<<"$out"; then edge403=$((edge403 + 1)); fi
done
n429=$(grep -o 429 <<<"$codes" | wc -l | tr -d ' ')
if [ "$edge403" = 6 ]; then
  pass "6 chat requests with 6 forged IPs: $codes(Cloudflare refused them before they reached the service)"
elif [ "$n429" -ge 4 ]; then
  pass "6 chat requests with 6 forged IPs: $codes(counted as one visitor)"
else
  bad "6 chat requests with 6 forged IPs: $codes(the forged header was believed: restrict client_ip.trusted_proxies)"
fi

echo "4. A limited request gets a usable 429"
# Send chat requests until one is refused (at most 4: the burst is 2).
resp=""
for _ in $(seq 4); do
  resp=$(curl -s -D - -X POST "$API/agent/chat" | tr -d '\r')
  grep -q '^HTTP/[0-9.]* 429' <<<"$resp" && break
done
grep -q '^HTTP/[0-9.]* 429' <<<"$resp" && pass "status 429" || bad "status is not 429"
grep -qi '^retry-after: [1-9]' <<<"$resp" && pass "Retry-After: $(grep -i '^retry-after' <<<"$resp" | cut -d' ' -f2)" || bad "no Retry-After"
grep -q '"retryAfterSeconds"' <<<"$resp" && pass "JSON body with error and retryAfterSeconds" || bad "body is not floodGate's JSON"

echo "5. floodGate's /metrics is not public"
code=$(curl -s -o /dev/null -w '%{http_code}' "$API/metrics")
[ "$code" != 200 ] && pass "/metrics without a token: $code" || bad "/metrics without a token: 200 (set FLOODGATE_METRICS_TOKEN)"

echo
if [ "$fail" = 0 ]; then
  echo "All checks passed. Still check by hand: pages load, and Ask PropSight streams an answer."
else
  echo "Some checks failed."
fi
exit "$fail"
