#!/usr/bin/env bash
#
# Feeds randomised activity events into the pipeline so the dashboard has
# something live to show. The ingestion endpoint and the dashboard are the same
# app, so this just posts to :8080.
#
# Usage:
#   ./scripts/generate-traffic.sh            # ~5 events/sec until Ctrl-C
#   ./scripts/generate-traffic.sh 20         # ~20 events/sec
#
set -euo pipefail

INGEST_URL="${INGEST_URL:-http://localhost:8080/api/v1/track}"
RATE="${1:-5}"                 # events per second
SLEEP=$(awk "BEGIN { print 1.0 / $RATE }")

USERS=(user-1 user-2 user-3 user-42 user-77 user-99)
PRODUCTS=(prod-A prod-B prod-C prod-D prod-E)
PAGES=(/ /deals /search /products/widget /cart /checkout)
# Weighted toward page views so the per-user and traffic panels stay busy.
TYPES=(PAGE_VIEW PAGE_VIEW PAGE_VIEW CLICK SEARCH ADD_TO_CART WISHLIST_ADD PURCHASE)

echo "Sending ~${RATE} events/sec to ${INGEST_URL} (Ctrl-C to stop)"

while true; do
  USER=${USERS[$RANDOM % ${#USERS[@]}]}
  TYPE=${TYPES[$RANDOM % ${#TYPES[@]}]}
  PAGE=${PAGES[$RANDOM % ${#PAGES[@]}]}

  # Attach a productId only for product-related events.
  PRODUCT_FIELD=""
  case "$TYPE" in
    ADD_TO_CART|PURCHASE|WISHLIST_ADD)
      PRODUCT_FIELD=", \"productId\": \"${PRODUCTS[$RANDOM % ${#PRODUCTS[@]}]}\"" ;;
  esac

  curl -s -o /dev/null -X POST "$INGEST_URL" \
    -H "Content-Type: application/json" \
    -d "{ \"userId\": \"$USER\", \"eventType\": \"$TYPE\", \"page\": \"$PAGE\"$PRODUCT_FIELD }" \
    || echo "post failed (is the app running on :8080?)"

  sleep "$SLEEP"
done
